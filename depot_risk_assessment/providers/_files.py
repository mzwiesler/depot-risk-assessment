"""Read composition files and check that they have the expected content."""

import csv
import io
import pathlib
import zipfile
from collections.abc import Iterable, Sequence

import pandas as pd
from openpyxl import load_workbook

from depot_risk_assessment.errors import DepotRiskError


def invalid_file(provider: str, path: pathlib.Path, reason: str) -> DepotRiskError:
    return DepotRiskError(f"{path.name} is not a valid composition file of {provider}: {reason}")


def select_columns(table: pd.DataFrame, columns: dict[str, str], provider: str, path: pathlib.Path) -> pd.DataFrame:
    """Return the columns {name in the file: new name}, with only the rows that have a weight ("Gewichtung")."""
    missing = [column for column in columns if column not in table.columns]
    if missing:
        raise invalid_file(provider, path, f"missing columns {missing}")
    df = table[list(columns)].rename(columns=columns)
    try:
        weights = df["Gewichtung"].mask(df["Gewichtung"].isin(["", "-", "N/A"])).astype(float)
    except ValueError as e:
        raise invalid_file(provider, path, f"unexpected weight, {e}") from None
    df = df.assign(Gewichtung=weights)[weights.fillna(0) != 0]
    if df.empty:
        raise invalid_file(provider, path, "no holding with a weight")
    return df


def _below_header(rows: list[Sequence], names: Iterable[str]) -> pd.DataFrame:
    """The table below the first row with the most of these column names; the files have some text above it."""
    rows = rows or [[]]
    header = max(rows, key=lambda row: len(set(names).intersection(row)))
    below = [dict(zip(header, row, strict=False)) for row in rows[rows.index(header) + 1 :]]
    return pd.DataFrame(below, columns=[name for name in names if name in header])


def read_csv(path: pathlib.Path, columns: dict[str, str], provider: str) -> pd.DataFrame:
    """Read a CSV file, see select_columns(). All cells are text, so that a ticker like NA, 0700 or 1E5 stays."""
    try:
        with path.open(encoding="utf-8-sig", newline="") as file:
            rows = list(csv.reader(file))
    except (UnicodeDecodeError, csv.Error) as e:
        raise invalid_file(provider, path, f"no CSV file, {e}") from None
    return select_columns(_below_header(rows, columns), columns, provider, path)


def read_xlsx(path: pathlib.Path, columns: dict[str, str], provider: str) -> pd.DataFrame:
    """Read an XLSX file, see select_columns(). Without the styles, because openpyxl fails on invalid ones."""
    without_styles = io.BytesIO()
    try:
        with zipfile.ZipFile(path) as source, zipfile.ZipFile(without_styles, "w") as target:
            for item in source.infolist():
                if item.filename != "xl/styles.xml":
                    target.writestr(item, source.read(item))
        rows = list(load_workbook(without_styles, read_only=True, data_only=True).active.iter_rows(values_only=True))
    except (zipfile.BadZipFile, KeyError) as e:
        raise invalid_file(provider, path, f"no XLSX file, {e}") from None
    return select_columns(_below_header(rows, columns), columns, provider, path)
