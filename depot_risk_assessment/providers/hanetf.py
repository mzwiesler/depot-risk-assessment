import pathlib

import pandas as pd

from depot_risk_assessment.labels import CASH_SECTOR
from depot_risk_assessment.providers._base import cut_par_value
from depot_risk_assessment.providers._files import check_total, read_xlsx
from depot_risk_assessment.providers._http import fetch

name = "hanetf"
suffix = ".xlsx"

_COLUMNS = {"Security Description": "Name", "ISIN": "ISIN", "Exposure Country": "Standort", "Weight": "Gewichtung"}


def download(source_id: str, target: pathlib.Path) -> None:
    """source_id: the name of the holdings page."""
    # The site refuses the default name "python-requests".
    headers = {"User-Agent": "etf-holdings-download/1.0"}
    target.write_bytes(fetch(f"https://etp.hanetf.com/{source_id}", headers=headers))


def read(path: pathlib.Path) -> pd.DataFrame:
    df = read_xlsx(path, _COLUMNS, name)
    check_total(df, name, path)
    # The file has no sectors, and it marks cash by the country.
    sector = pd.Series(CASH_SECTOR, index=df.index).where(df["Standort"] == "Cash")
    return df.assign(Name=cut_par_value(df["Name"]), Sektor=sector)
