"""The numbers behind the dashboard: pure functions on the merged output CSV, without Streamlit."""

from pathlib import Path

import pandas as pd

UNKNOWN = "Unbekannt"
OTHER = "Übrige"

# Text that means "no value" per column. Everywhere else "NA" is a ticker or a name (National Bank of Canada).
_MISSING = {column: ["", "NA"] for column in ("Sektor", "Standort", "Wert", "Type")}


def read_merged(path: str | Path) -> pd.DataFrame:
    """Read the output CSV of the pipeline. Missing labels become UNKNOWN, so that filters cannot drop them."""
    # str: a column that is empty in every row must not become a float column
    text_columns = dict.fromkeys(["Emittententicker", "Name", "Sektor", "Standort", "Type"], str)
    df = pd.read_csv(path, dtype=text_columns, keep_default_na=False, na_values=_MISSING)
    labels = ["Sektor", "Standort", "Type"]
    df[labels] = df[labels].fillna(UNKNOWN)
    return df


def filter_positions(df: pd.DataFrame, types: list[str], sectors: list[str], countries: list[str]) -> pd.DataFrame:
    return df[df["Type"].isin(types) & df["Sektor"].isin(sectors) & df["Standort"].isin(countries)]


def _shares(values: pd.Series) -> pd.Series:
    """Percent of the total. Not defined (NaN) unless the total is positive; short positions can prevent that."""
    total = values.sum()
    return values / total * 100 if total > 0 else values * float("nan")


def breakdown(df: pd.DataFrame, column: str, top: int = 15) -> pd.DataFrame:
    """Value and share per label of `column`, largest first; all labels after the first `top` as one last row."""
    values = df.groupby(column)["Wert"].sum().sort_values(ascending=False, kind="stable")
    if len(values) > top:
        values = pd.concat([values.iloc[:top], pd.Series({OTHER: values.iloc[top:].sum()})])
    return pd.DataFrame({column: values.index, "Wert": values.to_numpy(), "Share": _shares(values).to_numpy()})


def consolidated_positions(df: pd.DataFrame) -> pd.DataFrame:
    """One row per company name, largest first.

    Sektor and Standort are those of the largest row that knows them; Types lists what the value comes from.
    """
    by_size = df.sort_values("Wert", ascending=False, kind="stable")
    labels = ["Sektor", "Standort"]
    by_size[labels] = by_size[labels].mask(by_size[labels] == UNKNOWN)
    positions = by_size.groupby("Name").agg(
        Sektor=("Sektor", "first"),  # "first" skips missing values
        Standort=("Standort", "first"),
        Wert=("Wert", "sum"),
        Types=("Type", lambda types: ", ".join(sorted(set(types)))),
    )
    positions[labels] = positions[labels].fillna(UNKNOWN)
    positions["Share"] = _shares(positions["Wert"])
    positions = positions.sort_values("Wert", ascending=False, kind="stable").reset_index()
    return positions[["Name", "Sektor", "Standort", "Wert", "Share", "Types"]]


def positions_csv(positions: pd.DataFrame) -> bytes:
    """CSV for the download button, as a German Excel expects it: ";", decimal comma, byte order mark."""
    return positions.to_csv(index=False, sep=";", decimal=",").encode("utf-8-sig")
