"""Read composition files and check that they have the expected content."""

import csv
import io
import pathlib
import zipfile
from collections.abc import Iterable, Sequence
from xml.etree.ElementTree import ParseError

import pandas as pd
from openpyxl import load_workbook

from depot_risk_assessment.errors import DepotRiskError


def invalid_file(provider: str, path: pathlib.Path, reason: str) -> DepotRiskError:
    return DepotRiskError(f"{path.name} is not a valid composition file of {provider}: {reason}")


def select_columns(table: pd.DataFrame, columns: dict[str, str], provider: str, path: pathlib.Path) -> pd.DataFrame:
    """Return the columns {name in the file: new name}, with the weights ("Gewichtung") as numbers, 0 if missing."""
    missing = [column for column in columns if column not in table.columns]
    if missing:
        raise invalid_file(provider, path, f"missing columns {missing}")
    df = table[list(columns)].rename(columns=columns)
    df["Gewichtung"] = to_numbers(df["Gewichtung"], provider, path)
    if (df["Gewichtung"] == 0).all():
        raise invalid_file(provider, path, "no holding with a weight")
    return df


def to_numbers(weights: pd.Series, provider: str, path: pathlib.Path) -> pd.Series:
    try:
        return weights.mask(weights.isin(["", "-", "N/A"])).astype(float).fillna(0)
    except ValueError as e:
        raise invalid_file(provider, path, f"unexpected weight, {e}") from None


def check_total(df: pd.DataFrame, provider: str, path: pathlib.Path) -> None:
    """Raise unless the weights are fractions that add up to 1, give or take 0.05 (real funds: 0.999 to 1.012).

    Otherwise to_holdings() would make up for missing holdings by enlarging the other ones.
    """
    total = df["Gewichtung"].sum()
    if abs(total - 1) > 0.05:
        reason = "holdings are missing" if total < 1 else "rows are counted twice"
        raise invalid_file(provider, path, f"the weights add up to {total * 100:.1f} %, so {reason}")


def _below_header(rows: list[Sequence], names: Iterable[str]) -> pd.DataFrame:
    """The table below the first row with the most of these column names, without blank rows. Text may be above it."""
    rows = rows or [[]]
    header = max(rows, key=lambda row: len(set(names).intersection(row)))
    below = [dict(zip(header, row, strict=False)) for row in rows[rows.index(header) + 1 :] if any(row)]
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
    except (zipfile.BadZipFile, KeyError, ParseError) as e:
        raise invalid_file(provider, path, f"no XLSX file, {e}") from None
    return select_columns(_below_header(rows, columns), columns, provider, path)
