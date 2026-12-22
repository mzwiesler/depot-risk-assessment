"""Loading the user's holdings (depot.csv) and resolving which positions are held on the evaluation date."""

import csv
import datetime
import io
import logging
import math
import pathlib
import re

import pandas as pd

from depot_risk_assessment.finance_data import get_infos_for
from depot_risk_assessment.settings import DATE_FORMAT
from depot_risk_assessment.ticker_config import EtfSource
from depot_risk_assessment.validation import PipelineValidationError, validate_columns

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = ["wkn", "ticker", "info", "type"]

# Comma as decimal separator, optionally with dots between groups of three digits: 0,5 or 1.234,5
_COMMA_DECIMAL = re.compile(r"[+-]?(\d+|\d{1,3}(\.\d{3})+),\d+")
# 1.234 may be meant as a decimal number or as a German "one thousand two hundred thirty-four"
_AMBIGUOUS = re.compile(r"[+-]?[1-9]\d{0,2}\.\d{3}")
# Cannot be a thousands separator: 0.123 (a group cannot start with 0) or not exactly three digits after the dot
_DECIMAL_DOT = re.compile(r"[+-]?(0\.\d+|\d*\.(\d{1,2}|\d{4,}))")
_DATE_LIKE = re.compile(r"\s*\d{1,4}[./-]\d{1,2}[./-]\d{1,4}\s*")


def read_depot(path: str | pathlib.Path) -> pd.DataFrame:
    """Read depot.csv (semicolon separated) and check that the mandatory columns exist."""
    path = pathlib.Path(path)
    if not path.exists():
        raise FileNotFoundError(
            f"Depot file not found at {path}. Copy data/depot.example.csv to {path} and fill in your holdings."
        )
    text = _read_text(path)
    try:
        header = pd.read_csv(io.StringIO(text), sep=";", nrows=0)
        validate_columns(header, REQUIRED_COLUMNS, context=str(path))
        _check_field_counts(text, len(header.columns), path)
        quantity_columns = date_columns(header)
        for col in header.columns:
            if col not in quantity_columns and _DATE_LIKE.fullmatch(str(col)):
                logger.warning(f"Column {col!r} in {path} is ignored: quantity columns must be named DD.MM.YYYY")
        depot = pd.read_csv(
            io.StringIO(text),
            sep=";",
            index_col=False,  # otherwise a trailing ";" on every row shifts all columns by one
            # str: a label column that is empty in the whole file must not become a float column
            dtype=dict.fromkeys([*REQUIRED_COLUMNS, "Sektor", "Standort"], str),
        )
        # Quantities are read as raw text, so that pandas does not turn entries like "n/a" into "not held".
        raw = pd.read_csv(
            io.StringIO(text),
            sep=";",
            index_col=False,
            dtype=dict.fromkeys(quantity_columns, str),
            keep_default_na=False,
            na_values=[""],  # an unnamed column after a trailing ";" must count as empty
        )
    except pd.errors.EmptyDataError:
        raise PipelineValidationError(f"The depot file {path} is empty.") from None
    except pd.errors.ParserError as e:
        raise PipelineValidationError(f"Cannot read {path}: {str(e).strip()}") from None
    depot[quantity_columns] = raw[quantity_columns].apply(lambda col: col.str.strip()).replace("", None)
    depot = depot.dropna(how="all").reset_index(drop=True)  # Excel leaves ";;;;" lines at the end
    for col in ["wkn", "ticker", "info"]:
        depot[col] = depot[col].str.strip().replace("", None)
    depot["wkn"] = depot["wkn"].str.upper()  # as in ticker_config.py
    depot["type"] = depot["type"].str.strip().str.lower()
    depot["info"] = depot["info"].fillna(depot["ticker"])
    return depot


def _check_field_counts(text: str, expected: int, path: pathlib.Path) -> None:
    """Fail on a row with surplus values (an unquoted ";"), which pandas may drop or shift without an error."""
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=";")
    for row in reader:
        if any(field.strip() for field in row[expected:]):
            raise PipelineValidationError(
                f"Cannot read {path}: Expected {expected} fields in line {reader.line_num}, saw {len(row)}. "
                'Put a value that contains ";" in double quotes.'
            )


def _read_text(path: pathlib.Path) -> str:
    """Decode the depot file: UTF-8 (with or without BOM), or else cp1252 as written by a German Excel."""
    data = path.read_bytes()
    for encoding in ["utf-8-sig", "cp1252"]:
        try:
            return data.decode(encoding)
        except UnicodeDecodeError:
            continue
    raise PipelineValidationError(f"Cannot read {path}: it is not a UTF-8 or cp1252 text file.")


def date_columns(depot: pd.DataFrame) -> list[str]:
    """Return the quantity columns (named DD.MM.YYYY), oldest first."""
    dates = []
    for col in depot.columns:
        try:
            dates.append((datetime.datetime.strptime(str(col), DATE_FORMAT), col))
        except ValueError:
            continue
    return [col for _, col in sorted(dates)]


def resolve_eval_date(depot: pd.DataFrame, requested: str | None = None) -> str:
    """Pick the quantity column to evaluate: the requested one, or else the latest column that has any quantity."""
    available = date_columns(depot)
    if requested is not None:
        if requested not in available:
            raise PipelineValidationError(
                f"Evaluation date {requested!r} is not a column in the depot. Available dates: {available}"
            )
        return requested
    filled = [col for col in available if depot[col].notna().any()]
    if not filled:
        raise PipelineValidationError(
            f"The depot has no quantity column in {DATE_FORMAT.replace('%', '')} format with values. "
            f"Columns found: {list(depot.columns)}"
        )
    return filled[-1]


def _uses_decimal_dot(depot: pd.DataFrame) -> bool:
    """Whether the quantities of the whole depot show that a dot is the decimal separator."""
    cells = [str(value).strip() for col in date_columns(depot) for value in depot[col].dropna()]
    return not any("," in cell for cell in cells) and any(_DECIMAL_DOT.fullmatch(cell) for cell in cells)


def _parse_quantity(raw: object, wkn: str, column: str, decimal_dot: bool) -> float:
    """Turn one cell of a quantity column into a number; an empty cell is 0."""
    if pd.isna(raw) or not str(raw).strip():
        return 0.0
    text = str(raw).strip()
    if not decimal_dot and _AMBIGUOUS.fullmatch(text):
        raise PipelineValidationError(
            f"Invalid quantity for wkn {wkn} in column {column}: {raw!r} is ambiguous: "
            f"write {text.replace('.', '')} or {text.replace('.', ',')}, using a comma for all decimals."
        )
    if "," in text:
        text = text.replace(".", "").replace(",", ".") if _COMMA_DECIMAL.fullmatch(text) else ""
    try:
        value = float(text)
    except ValueError:
        value = math.nan
    if not math.isfinite(value):
        raise PipelineValidationError(
            f"Invalid quantity for wkn {wkn} in column {column}: {raw!r}. Use a number such as 12, 0,5 or 1.234,5."
        )
    if value < 0:
        raise PipelineValidationError(f"Negative quantity for wkn {wkn} in column {column}: {raw!r}.")
    return value


def held_positions(depot: pd.DataFrame, eval_date: str) -> pd.DataFrame:
    """Keep only the rows that have a positive quantity on eval_date."""
    decimal_dot = _uses_decimal_dot(depot)
    quantity = pd.Series(
        [
            _parse_quantity(raw, wkn, eval_date, decimal_dot)
            for wkn, raw in zip(depot["wkn"], depot[eval_date], strict=True)
        ],
        index=depot.index,
        dtype=float,
    )
    if decimal_dot:
        read_as_decimal = [
            wkn
            for wkn, raw in zip(depot["wkn"], depot[eval_date], strict=True)
            if _AMBIGUOUS.fullmatch(str(raw).strip())
        ]
        if read_as_decimal:
            logger.info(
                f"Quantities of wkn {read_as_decimal} read as decimals (e.g. 1.234 is one point two three four), "
                "because other quantities in the depot use a decimal dot."
            )
    held = depot[quantity > 0]
    held = held.assign(**{eval_date: quantity[quantity > 0]})
    untyped = held.loc[held["type"].fillna("") == "", "wkn"].tolist()
    if untyped:
        raise PipelineValidationError(f"Empty 'type' in the depot for wkn {untyped} (e.g. etf, aktie, etc, krypto).")
    without_ticker = held["wkn"].fillna(held["info"])[held["ticker"].isna()].tolist()
    if without_ticker:
        raise PipelineValidationError(
            f"Empty 'ticker' in the depot for wkn {without_ticker} (it must be a Yahoo Finance symbol, e.g. EQQQ.DE)."
        )
    return held.reset_index(drop=True)


def enrich_with_market_data(depot: pd.DataFrame, eval_date: str) -> pd.DataFrame:
    """Add Price/Sektor/Standort from Yahoo Finance and compute Wert (value in EUR).

    Sektor/Standort values already present in the depot file take precedence over Yahoo's.
    """
    logger.info(f"Fetching market data for {len(depot)} positions")
    depot = depot.reset_index(drop=True)  # Yahoo results are aligned by position
    infos = get_infos_for(depot["ticker"].to_list())
    for col in ["Sektor", "Standort"]:
        if col in depot.columns:
            depot[col] = depot[col].fillna(infos[col])
        else:
            depot[col] = infos[col]
    depot["Price"] = infos["Price"]

    missing = depot[depot["Price"].isna()]
    if len(missing) > 0:
        raise PipelineValidationError(
            f"No price found for tickers {missing['ticker'].tolist()}. Check the 'ticker' column in the depot "
            "(it must be a Yahoo Finance symbol, e.g. EQQQ.DE)."
        )

    depot["Wert"] = depot["Price"] * depot[eval_date]
    logger.info(f"Depot value with the quantities of {eval_date} at today's prices: €{depot['Wert'].sum():,.2f}")
    return depot


def split_etfs(depot: pd.DataFrame, ticker_config: dict[str, EtfSource]) -> tuple[dict[str, EtfSource], list[str]]:
    """Split held ETFs into those with a composition config (resolvable) and those without.

    Returns the subset of ticker_config for held ETFs, and the WKNs of held ETFs that have no config.
    """
    etf_wkns = depot.loc[depot["type"] == "etf", "wkn"].tolist()
    configured = {wkn: ticker_config[wkn] for wkn in etf_wkns if wkn in ticker_config}
    unconfigured = [wkn for wkn in etf_wkns if wkn not in ticker_config]
    return configured, unconfigured
