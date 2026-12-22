import pathlib

import pandas as pd

from depot_risk_assessment.labels import CASH_SECTOR
from depot_risk_assessment.providers._files import check_total, read_xlsx
from depot_risk_assessment.providers._http import fetch

name = "xtrackers"
suffix = ".xlsx"

_COLUMNS = {
    "Name": "Name",
    "ISIN": "ISIN",
    "Country": "Standort",
    "Type of Security": "Type of Security",
    "Industry Classification": "Sektor",
    "Weighting": "Gewichtung",
}


def download(source_id: str, target: pathlib.Path) -> None:
    """source_id: the ISIN."""
    target.write_bytes(fetch(f"https://etf.dws.com/etfdata/export/DEU/DEU/excel/product/constituent/{source_id}/"))


def read(path: pathlib.Path) -> pd.DataFrame:
    df = read_xlsx(path, _COLUMNS, name)
    check_total(df, name, path)
    return df.assign(Sektor=df["Sektor"].mask(df["Type of Security"] == "Cash", CASH_SECTOR))
