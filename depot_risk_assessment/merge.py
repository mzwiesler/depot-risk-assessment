"""Merge the holdings of all ETFs into one row per company."""

import logging

import pandas as pd

from depot_risk_assessment.companies import by_name, by_ticker
from depot_risk_assessment.isin_cache import get_infos_from_yahoo
from depot_risk_assessment.labels import canonical_country, canonical_sector
from depot_risk_assessment.schemas import OUTPUT_COLUMNS
from depot_risk_assessment.validation import validate_value_balance

logger = logging.getLogger(__name__)


def _fill_from_yahoo(holdings: pd.DataFrame, isin_cache: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Fill what is missing in the rows that have an ISIN but no ticker; return them and the extended cache."""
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
    return holdings.assign(**{column: holdings[column].fillna(found[column]) for column in found}), isin_cache


def _collapse(holdings: pd.DataFrame, key: pd.Series) -> pd.DataFrame:
    """Sum up the rows with the same key; each label is the first known one, starting at the largest position.

    Rows without a key stay as they are.
    """
    by_size = holdings.assign(key=key).sort_values(["Wert", "Name"], ascending=[False, True])
    groups = by_size.groupby("key", sort=False)
    collapsed = groups.first().assign(Wert=groups["Wert"].sum())
    return pd.concat([collapsed, holdings[key.isna()]], ignore_index=True)


def merge_all_etfs(etfs: list[pd.DataFrame], isin_cache: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Merge the holdings (HOLDING_COLUMNS) of all ETFs; return OUTPUT_COLUMNS and the extended ISIN cache."""
    if not etfs:
        return pd.DataFrame(columns=OUTPUT_COLUMNS).astype({"Wert": float}), isin_cache

    holdings = pd.concat(etfs, ignore_index=True)
    total = holdings["Wert"].sum()
    merged = _collapse(holdings, holdings["ISIN"])
    # After the ISINs, so that the ticker of any fund wins over the one of Yahoo, which may be a foreign listing.
    merged, isin_cache = _fill_from_yahoo(merged, isin_cache)
    merged = _collapse(merged, by_ticker(merged))
    merged = _collapse(merged, by_name(merged))
    # Not earlier: a row without a ticker must be able to take over the ticker of a row with the same name.
    merged["Emittententicker"] = merged["Emittententicker"].fillna(merged["Name"])

    validate_value_balance(merged["Wert"].sum(), total, context="the ETF merge")
    logger.info(f"Merged {len(holdings)} holdings of {len(etfs)} ETFs into {len(merged)} (€{total:,.2f})")
    return merged.assign(Type="ETF")[OUTPUT_COLUMNS], isin_cache
