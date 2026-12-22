"""Merge the holdings of all ETFs into one row per company."""

import logging

import pandas as pd

from depot_risk_assessment.companies import by_name, by_ticker
from depot_risk_assessment.isin_cache import get_infos_from_yahoo
from depot_risk_assessment.labels import canonical_country, canonical_sector
from depot_risk_assessment.schemas import OUTPUT_COLUMNS
from depot_risk_assessment.validation import validate_value_balance

logger = logging.getLogger(__name__)


def _fill_from_yahoo(holdings: pd.DataFrame, isin_cache: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    """Fill what is missing in the rows that have an ISIN but no ticker.

    Returns all rows, the extended cache, and the values of the rows that Yahoo gave no answer for.
    """
    isins = holdings["ISIN"].where(holdings["Emittententicker"].isna())
    new = get_infos_from_yahoo(holdings[isins.notna()], isin_cache)
    if not new.empty:
        logger.info(f"Found {len(new)} new ISINs on Yahoo")
        isin_cache = pd.concat([isin_cache, new], ignore_index=True)
    known = isin_cache.set_index("ISIN")
    symbols = isins.map(known["Symbol"]).astype("str")
    found = {
        "Emittententicker": symbols.str.replace(r"\..*", "", regex=True),  # without the exchange, as in SAP.DE
        "Sektor": canonical_sector(isins.map(known["Sektor"])),
        "Standort": canonical_country(isins.map(known["Standort"])),
    }
    # "No result" is an answer and is in the cache; only a failed or refused lookup is not.
    not_looked_up = holdings.loc[isins.notna() & ~isins.isin(isin_cache["ISIN"]), "Wert"]
    filled = holdings.assign(**{column: holdings[column].fillna(found[column]) for column in found})
    return filled, isin_cache, not_looked_up


def _collapse(holdings: pd.DataFrame, key: pd.Series) -> pd.DataFrame:
    """Sum up the rows with the same key; each label is the first known one, starting at the largest position.

    Rows without a key stay as they are.
    """
    by_size = holdings.assign(key=key).sort_values(["Wert", "Name"], ascending=[False, True])
    groups = by_size.groupby("key", sort=False)
    collapsed = groups.first().assign(Wert=groups["Wert"].sum())
    return pd.concat([collapsed, holdings[key.isna()]], ignore_index=True)


def merge_all_etfs(etfs: list[pd.DataFrame], isin_cache: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    """Merge the holdings (HOLDING_COLUMNS) of all ETFs.

    Returns OUTPUT_COLUMNS, the extended ISIN cache, and the values of the holdings whose lookup on Yahoo failed.
    """
    if not etfs:
        # Text columns also without rows: columns of the type object make the final merge fail.
        empty = pd.DataFrame(columns=OUTPUT_COLUMNS).astype(dict.fromkeys(OUTPUT_COLUMNS, "str") | {"Wert": float})
        return empty, isin_cache, empty["Wert"]

    holdings = pd.concat(etfs, ignore_index=True)
    total = holdings["Wert"].sum()
    merged = _collapse(holdings, holdings["ISIN"])
    # After the ISINs, so that the ticker of any fund wins over the one of Yahoo, which may be a foreign listing.
    merged, isin_cache, not_looked_up = _fill_from_yahoo(merged, isin_cache)
    merged = _collapse(merged, by_ticker(merged))
    merged = _collapse(merged, by_name(merged))
    # Not earlier: a row without a ticker must be able to take over the ticker of a row with the same name.
    merged["Emittententicker"] = merged["Emittententicker"].fillna(merged["Name"])

    validate_value_balance(merged["Wert"].sum(), total, context="the ETF merge")
    logger.info(f"Merged {len(holdings)} holdings of {len(etfs)} ETFs into {len(merged)} (€{total:,.2f})")
    return merged.assign(Type="ETF")[OUTPUT_COLUMNS], isin_cache, not_looked_up
