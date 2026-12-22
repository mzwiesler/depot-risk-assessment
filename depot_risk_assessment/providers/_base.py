import pathlib
from typing import Protocol

import pandas as pd

from depot_risk_assessment.dataframe_ops import rescale
from depot_risk_assessment.errors import DepotRiskError


class ETFProvider(Protocol):
    editor_name: str
    identifier_type: str  # "isin" or "ticker"

    def read(self, file_path: pathlib.Path) -> pd.DataFrame: ...

    def normalize(self, df: pd.DataFrame, total_value: float, sector_mapping: dict[str, str]) -> pd.DataFrame: ...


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


def _finalize(df: pd.DataFrame, total_value: float) -> pd.DataFrame:
    df = df.copy()
    # Not every provider file has sector/country; downstream merges expect the columns (filled later from Yahoo).
    for col in ["Sektor", "Standort"]:
        if col not in df.columns:
            df[col] = None
    df["Gewichtung"] = rescale(df["Gewichtung"])
    df["Wert"] = round(df["Gewichtung"] * total_value / 100, 2)
    return df
