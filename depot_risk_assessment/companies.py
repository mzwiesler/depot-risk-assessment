"""Decide which rows are the same company, although funds, Yahoo and the depot spell tickers and names differently.

Rows with the same ticker and country, or with the same name, are candidates. Two candidates are still different
companies if both sectors are known and differ, and additionally
- for the same ticker: the first words of their names differ (BAC.DE is Verizon, BAC is Bank of America),
- for the same name: both countries are known and differ (EQT in Sweden and EQT in the United States).
"""

import re
from itertools import combinations

import pandas as pd

from depot_risk_assessment.labels import fold_text


def normalize_ticker(ticker: str) -> str:
    """Return the same text for all spellings of a ticker: NOVO B and NOVO-B, BRKB and BRK-B, 700 and 0700.

    The leading zeros of a six-digit code (Shenzhen, Korea) stay, because 002601 and 2601 (Hong Kong) are two
    companies in the same country.
    """
    key = "".join(char for char in ticker.upper() if char.isalnum())
    if key.isdigit() and len(key) < 6:
        key = key.lstrip("0") or "0"
    return key or ticker


def _first_word(name: str) -> str:
    match = re.search(r"[^\W_]+", name)
    return match[0].casefold() if match else ""


def _number_companies(sectors: list[str], details: list[str]) -> list[int]:
    """Number the companies among candidates; detail is the first word or the country, an empty text is unknown.

    Rows that share a sector or a detail belong together. What is left without a known sector and detail could be any
    of the companies: it is only added if there is no choice. So the order of the rows does not matter.
    """
    numbers = list(range(len(sectors)))
    for i, j in combinations(range(len(sectors)), 2):
        if (sectors[i] and sectors[i] == sectors[j]) or (details[i] and details[i] == details[j]):
            numbers = [numbers[i] if number == numbers[j] else number for number in numbers]
    known = {number for number, sector, detail in zip(numbers, sectors, details, strict=True) if sector and detail}
    return numbers if len(known) > 1 else [0] * len(numbers)


def _company_ids(positions: pd.DataFrame, candidates: pd.Series, details: pd.Series) -> pd.Series:
    """Extend the key that candidates have in common by the number of the company. Missing without a key."""
    sectors, details = positions["Sektor"].fillna(""), details.fillna("")
    numbers = pd.Series(0, index=positions.index)
    for rows in candidates.groupby(candidates).groups.values():
        if len(rows) > 1:
            numbers[rows] = _number_companies(sectors[rows].tolist(), details[rows].tolist())
    return candidates + "|" + numbers.astype("str")


def by_ticker(positions: pd.DataFrame) -> pd.Series:
    """Company ids of rows with the same ticker and country. Missing without a ticker; unknown countries are equal."""
    tickers = positions["Emittententicker"].map(normalize_ticker, na_action="ignore").astype("str")
    return _company_ids(positions, tickers + "|" + positions["Standort"].fillna(""), positions["Name"].map(_first_word))


def by_name(positions: pd.DataFrame) -> pd.Series:
    """Company ids of rows with the same name, ignoring case and spaces."""
    return _company_ids(positions, positions["Name"].map(fold_text), positions["Standort"])


def display_names(positions: pd.DataFrame) -> pd.Series:
    """One name per company, taken from its first row. If companies share a name, add the country: EQT (Schweden)."""
    positions = positions.assign(Name=positions.groupby(by_ticker(positions))["Name"].transform("first"))
    company = by_name(positions)
    first = positions.groupby(company)[["Name", "Standort"]].transform("first")
    is_shared = company.groupby(first["Name"].map(fold_text)).transform("nunique") > 1
    return first["Name"].where(~is_shared | first["Standort"].isna(), first["Name"] + " (" + first["Standort"] + ")")
