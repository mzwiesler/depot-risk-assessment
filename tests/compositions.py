"""Write small composition files in the formats that the providers use, with invented weights."""

import csv
import json
import pathlib
from collections.abc import Iterable

from openpyxl import Workbook

ISHARES_COLUMNS = (
    "Ticker,Name,Sector,Asset Class,Market Value,Weight (%),Notional Value,Shares,Price,Location,Exchange,"
    "Market Currency"
)
XTRACKERS_COLUMNS = [
    None,
    "Name",
    "ISIN",
    "Country",
    "Currency",
    "Exchange",
    "Type of Security",
    "Rating",
    "Primary Listing",
    "Industry Classification",
    "Weighting",
]
HANETF_COLUMNS = [
    "Security Description",
    "Shares",
    "Market Value (Base)",
    "Trading Currency",
    "SEDOL/CUSIP",
    "Exposure Country",
    "Region",
    "ISIN",
    "Weight",
]


def write_xlsx(path: pathlib.Path, rows: Iterable[Iterable]) -> None:
    workbook = Workbook()
    for row in rows:
        workbook.active.append(list(row))
    workbook.save(path)


def write_ishares(path: pathlib.Path, *rows: tuple) -> None:
    """Rows: ticker, name, sector, asset class, market value, country."""
    with path.open("w", encoding="utf-8", newline="") as file:
        file.write(f',"2026-12-18"\n\n{ISHARES_COLUMNS}\n')
        writer = csv.writer(file, quoting=csv.QUOTE_ALL, lineterminator="\n")
        for ticker, name, sector, asset_class, value, country in rows:
            # iShares rounds the weight to whole percent: here always 0
            writer.writerow([ticker, name, sector, asset_class, value, "0", value, "1", "1", country, "-", "USD"])


def write_amundi(path: pathlib.Path, *rows: tuple, total: int | None = None) -> None:
    """Rows: type, bbg, ISIN, name, weight, currency, sector, country."""
    fields = ["type", "bbg", "isin", "name", "weight", "currency", "sector", "countryOfRisk"]
    data = [{"compositionCharacteristics": dict(zip(fields, row, strict=True)), "weight": row[4]} for row in rows]
    composition = {"totalNumberOfInstruments": len(rows) if total is None else total, "compositionData": data}
    path.write_text(json.dumps({"products": [{"productId": "LU0000000001", "composition": composition}]}))


def write_xtrackers(path: pathlib.Path, *rows: tuple) -> None:
    """Rows: name, ISIN, country, type of security, sector, weight."""
    table = [
        [i, name, isin, country, "USD", "-", kind, "-", "-", sector, weight]
        for i, (name, isin, country, kind, sector, weight) in enumerate(rows, start=1)
    ]
    write_xlsx(path, [[], ["Legal text"], [], XTRACKERS_COLUMNS, *table])


def write_hanetf(path: pathlib.Path, *rows: tuple) -> None:
    """Rows: name, country, ISIN, weight."""
    table = [[name, 1, 1.0, "INR", "X", country, "Asia", isin, weight] for name, country, isin, weight in rows]
    write_xlsx(path, [["Fund As Of:18-12-2026"], [], [], HANETF_COLUMNS, [], *table, [], []])


def write_invesco(path: pathlib.Path, *rows: tuple) -> None:
    """Rows: name, ISIN, weight."""
    write_xlsx(path, [["Fund"], [], [], [], [], ["Full name", "ISIN", "Weight"], *rows])
