"""Write small composition files in the formats that the providers use, with invented weights."""

import csv
import datetime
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
    values = [float(row[4]) if str(row[4]).isdigit() else 0 for row in rows]
    # iShares rounds the weights to whole percent
    write_ishares_with_weights(
        path, *[(*row, round(v / (sum(values) or 1) * 100)) for row, v in zip(rows, values, strict=True)]
    )


def write_ishares_with_weights(path: pathlib.Path, *rows: tuple) -> None:
    """Rows: ticker, name, sector, asset class, market value, country, weight."""
    with path.open("w", encoding="utf-8", newline="") as file:
        file.write(f',"2026-12-18"\n\n{ISHARES_COLUMNS}\n')
        writer = csv.writer(file, quoting=csv.QUOTE_ALL, lineterminator="\n")
        for ticker, name, sector, asset_class, value, country, weight in rows:
            writer.writerow([ticker, name, sector, asset_class, value, weight, value, "1", "1", country, "-", "USD"])


def write_amundi(path: pathlib.Path, *rows: tuple, total: int | None = None, date: datetime.date | None = None) -> None:
    """Rows: type, bbg, ISIN, name, weight, currency, sector, country. The composition is of today by default."""
    date = (date or datetime.date.today()).isoformat()
    fields = ["type", "bbg", "isin", "name", "weight", "currency", "sector", "countryOfRisk"]
    data = [{"compositionCharacteristics": {"date": date, **dict(zip(fields, row, strict=True))}} for row in rows]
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
