import pathlib
from typing import Protocol

import pandas as pd

from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.isin_cache import is_isin, normalize_isin
from depot_risk_assessment.labels import canonical_country, canonical_sector


class ETFProvider(Protocol):
    editor_name: str

    def read(self, file_path: pathlib.Path) -> pd.DataFrame: ...

    def normalize(self, df: pd.DataFrame, total_value: float) -> pd.DataFrame:
        """Turn the result of read() into HOLDING_COLUMNS, see to_holdings()."""
        ...


_REGISTRY: dict[str, ETFProvider] = {}


def register(provider: ETFProvider) -> None:
    _REGISTRY[provider.editor_name] = provider


def get_provider(editor_name: str) -> ETFProvider:
    if editor_name not in _REGISTRY:
        raise ValueError(f"Unknown provider: {editor_name}. Registered: {list(_REGISTRY.keys())}")
    return _REGISTRY[editor_name]


def require_columns(df: pd.DataFrame, columns: list[str], file_path: pathlib.Path) -> pd.DataFrame:
    """Return df, or raise if it lacks the columns that every composition file of this provider has."""
    missing = [col for col in columns if col not in df.columns]
    if missing:
        raise DepotRiskError(f"{file_path} is not a valid composition file: missing columns {missing}")
    return df


def cut_par_value(df: pd.DataFrame) -> pd.DataFrame:
    """Shorten names like "ACME INC USD0.001" to "ACME INC", but keep "USD CASH"."""
    return df.assign(Name=df["Name"].str.strip().str.replace(r"\s+USD.*", "", regex=True))


def _text(column: pd.Series) -> pd.Series:
    """Strip a text column; empty cells and "-" are missing."""
    text = column.convert_dtypes().astype("str").str.strip()  # convert_dtypes: 700.0 -> 700
    return text.where(~text.isin(["", "-"]))


def to_holdings(df: pd.DataFrame, total_value: float) -> pd.DataFrame:
    """Return the composition of one ETF as HOLDING_COLUMNS, with the weights scaled to total_value.

    df needs the columns Name, Gewichtung (on any scale) and ISIN or Emittententicker; Sektor and Standort are optional.
    Rows without a weight are dropped.
    """
    if df.columns.intersection(["ISIN", "Emittententicker"]).empty:
        raise DepotRiskError(f"The composition has neither an ISIN nor a ticker column: {list(df.columns)}")
    df = df[df["Gewichtung"].fillna(0) != 0]
    df = df.reindex(columns=["ISIN", "Emittententicker", "Name", "Sektor", "Standort", "Gewichtung"])
    isin = df["ISIN"].map(normalize_isin).astype("str")
    isin = isin.where(isin.map(is_isin).astype(bool))  # cash rows have pseudo ISINs like NONE or _CURRENCYHKD
    ticker = _text(df["Emittententicker"])
    return pd.DataFrame(
        {
            "ISIN": isin,
            "Emittententicker": ticker,
            "Name": _text(df["Name"]).fillna(ticker).fillna(isin).fillna("Unbekannt"),
            "Sektor": canonical_sector(df["Sektor"]),
            "Standort": canonical_country(df["Standort"]),
            "Wert": df["Gewichtung"] / df["Gewichtung"].sum() * total_value,
        }
    )
