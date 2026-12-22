import pathlib
from typing import Protocol

import pandas as pd

from depot_risk_assessment.isin_cache import is_isin, normalize_isin
from depot_risk_assessment.labels import CASH_SECTOR, canonical_country, canonical_sector


class Provider(Protocol):
    """What a module in this package has to offer. Nothing outside of it knows the website or the file format."""

    name: str  # as in ticker_config.py
    suffix: str  # of the files, which are kept in the format of the provider

    def download(self, source_id: str, target: pathlib.Path) -> None:
        """Save the composition of the ETF source_id as target, or raise DownloadError."""
        ...

    def read(self, path: pathlib.Path) -> pd.DataFrame:
        """Return the columns that to_holdings() needs, or raise DepotRiskError if the file is not a valid one."""
        ...


def cut_par_value(names: pd.Series) -> pd.Series:
    """Shorten names like "ACME INC USD0.001" to "ACME INC", but keep "USD CASH"."""
    return names.str.strip().str.replace(r"\s+USD.*", "", regex=True)


def _text(column: pd.Series) -> pd.Series:
    """Strip a text column; empty cells and "-" are missing."""
    text = column.astype("str").str.strip()
    return text.where(~text.isin(["", "-"]))


def to_holdings(df: pd.DataFrame, total_value: float) -> pd.DataFrame:
    """Return the composition of one ETF as HOLDING_COLUMNS, with the weights scaled to total_value.

    df needs the columns Name, Gewichtung (on any scale) and ISIN or Emittententicker; Sektor and Standort are optional.
    Rows with the weight 0 are dropped.
    A holding with the sector CASH_SECTOR is no security. It has no identifier, because its ticker can be the one of a
    company (COP is the Colombian peso and ConocoPhillips), and no country, because that is only the one of a currency.
    """
    df = df[df["Gewichtung"] != 0].reindex(
        columns=["ISIN", "Emittententicker", "Name", "Sektor", "Standort", "Gewichtung"]
    )
    sector = canonical_sector(df["Sektor"])
    only_securities = ["ISIN", "Emittententicker", "Standort"]
    df[only_securities] = df[only_securities].mask(sector == CASH_SECTOR)
    isin = df["ISIN"].map(normalize_isin).astype("str")
    isin = isin.where(isin.map(is_isin).astype(bool))  # there are pseudo ISINs like NONE or _CURRENCYHKD
    ticker = _text(df["Emittententicker"])
    return pd.DataFrame(
        {
            "ISIN": isin,
            "Emittententicker": ticker,
            "Name": _text(df["Name"]).fillna(ticker).fillna(isin).fillna("Unbekannt"),
            "Sektor": sector,
            "Standort": canonical_country(df["Standort"]),
            "Wert": df["Gewichtung"] / df["Gewichtung"].sum() * total_value,
        }
    )
