"""Merge the holdings of all ETFs into one row per company."""

import logging

import pandas as pd

from depot_risk_assessment.isin_cache import get_infos_from_yahoo
from depot_risk_assessment.labels import canonical_country, canonical_sector
from depot_risk_assessment.schemas import OUTPUT_COLUMNS
from depot_risk_assessment.validation import validate_value_balance

logger = logging.getLogger(__name__)


def normalize_ticker(ticker: str) -> str:
    """Return the same text for all spellings of a ticker: NOVO B and NOVO-B, BRKB and BRK-B, 700 and 0700.

    The leading zeros of a six-digit code (Shenzhen, Korea) stay, because 002601 and 2601 (Hong Kong) are two
    companies in the same country.
    """
    key = "".join(char for char in ticker.upper() if char.isalnum())
    if key.isdigit() and len(key) < 6:
        key = key.lstrip("0") or "0"
    return key or ticker


def company_key(positions: pd.DataFrame) -> pd.Series:
    """Identify a company by normalized ticker and country (two unknown countries are equal). Missing without ticker."""
    tickers = positions["Emittententicker"].map(normalize_ticker, na_action="ignore").astype("str")
    return tickers + "|" + positions["Standort"].fillna("")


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
    groups = holdings.assign(key=key).sort_values("Wert", ascending=False, kind="stable").groupby("key", sort=False)
    collapsed = groups.first().assign(Wert=groups["Wert"].sum())
    return pd.concat([collapsed, holdings[key.isna()]], ignore_index=True)


def merge_all_etfs(etfs: list[pd.DataFrame], isin_cache: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Merge the holdings (HOLDING_COLUMNS) of all ETFs; return OUTPUT_COLUMNS and the extended ISIN cache."""
    if not etfs:
        return pd.DataFrame(columns=OUTPUT_COLUMNS).astype({"Wert": float}), isin_cache

    holdings = pd.concat(etfs, ignore_index=True)
    total = holdings["Wert"].sum()
    holdings, isin_cache = _fill_from_yahoo(holdings, isin_cache)

    merged = _collapse(holdings, holdings["ISIN"])
    merged = _collapse(merged, company_key(merged))
    merged = _collapse(merged, merged["Name"].str.strip().str.casefold())
    # Not earlier: a row without a ticker must be able to take over the ticker of a row with the same name.
    merged["Emittententicker"] = merged["Emittententicker"].fillna(merged["Name"])

    validate_value_balance(merged["Wert"].sum(), total, context="the ETF merge")
    logger.info(f"Merged {len(holdings)} holdings of {len(etfs)} ETFs into {len(merged)} (€{total:,.2f})")
    return merged.assign(Type="ETF")[OUTPUT_COLUMNS], isin_cache
