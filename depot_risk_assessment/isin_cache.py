import logging
import re

import pandas as pd

from depot_risk_assessment.finance_data import RateLimitError, get_ticker_info, search_symbol

logger = logging.getLogger(__name__)

_ISIN = re.compile(r"[A-Z]{2}[A-Z0-9]{9}[0-9]")


class LookupInterrupted(KeyboardInterrupt):
    """Ctrl+C during the lookup. `found` has the new cache rows so far, so that they can be saved."""

    def __init__(self, found: pd.DataFrame) -> None:
        super().__init__()
        self.found = found


def is_isin(value: object) -> bool:
    return isinstance(value, str) and _ISIN.fullmatch(value) is not None


def normalize_isin(value: object) -> object:
    """Strip and upper-case an ISIN; anything else is returned unchanged."""
    isin = value.strip().upper() if isinstance(value, str) else value
    return isin if is_isin(isin) else value


def get_info_from_yahoo(isin: str, name: str) -> dict[str, str | None]:
    """Symbol, sector and country of a holding, searched by ISIN and then by name. All None if Yahoo has no match."""
    symbol = search_symbol(isin)
    if symbol is None and pd.notna(name):
        logger.info(f"No Yahoo result for {isin}. Trying with name {name}")
        symbol = search_symbol(name)
    if symbol is None:
        logger.info(f"No Yahoo result for {isin} ({name})")
        return {"Symbol": None, "Sektor": None, "Standort": None}
    info = get_ticker_info(symbol)
    return {"Symbol": symbol, "Sektor": info.get("sector"), "Standort": info.get("country")}


def get_infos_from_yahoo(df: pd.DataFrame, ex_info: pd.DataFrame) -> pd.DataFrame:
    """Look up the holdings of df that are not in the cache ex_info yet and return the new cache rows."""
    known = set(ex_info["ISIN"])
    names, skipped = {}, []
    for isin, name in zip(df["ISIN"].map(normalize_isin), df["Name"], strict=True):
        if not is_isin(isin):
            skipped.append(isin)  # cash and currency rows have no real ISIN
        elif isin not in known:
            names.setdefault(isin, name)
    if skipped:
        logger.debug(f"Not looked up because they are no ISINs: {skipped}")
    if names:
        logger.info(f"Looking up {len(names)} ISINs on Yahoo, which can take minutes. The answers are kept.")

    new_data = []
    try:
        for isin, name in names.items():
            try:
                y_info = get_info_from_yahoo(isin, name)
            except RateLimitError as e:
                logger.warning(f"{e} Stopped the ISIN lookup after {len(new_data)} new entries.")
                break
            except Exception as e:
                logger.warning(f"Yahoo lookup for {isin} ({name}) failed: {e}")
                continue
            new_data.append({**y_info, "ISIN": isin, "Name": name})
    except KeyboardInterrupt:
        raise LookupInterrupted(pd.DataFrame(new_data)) from None
    return pd.DataFrame(new_data)
