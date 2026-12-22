import datetime
import json
import logging
import pathlib

import pandas as pd

from depot_risk_assessment.labels import CASH_SECTOR
from depot_risk_assessment.providers._files import check_total, invalid_file, select_columns
from depot_risk_assessment.providers._http import fetch

logger = logging.getLogger(__name__)

name = "amundi"
suffix = ".json"

_URL = "https://www.amundietf.de/mapi/ProductAPI/getProductsData"

_COLUMNS = {
    "date": "date",
    "type": "type",
    "bbg": "Emittententicker",
    "isin": "ISIN",
    "name": "Name",
    "weight": "Gewichtung",
    "currency": "currency",
    "sector": "Sektor",
    "countryOfRisk": "Standort",
}

_MAX_AGE = datetime.timedelta(days=30)
_today = datetime.date.today


def download(source_id: str, target: pathlib.Path) -> None:
    """source_id: the ISIN."""
    query = {
        "context": {"countryCode": "DEU", "languageCode": "de", "userProfileName": "RETAIL"},
        "productIds": [source_id],
        "productType": "PRODUCT",
        "characteristics": ["ISIN", "WKN"],
        "composition": {"compositionFields": list(_COLUMNS)},
    }
    target.write_bytes(fetch(_URL, json=query))


def read(path: pathlib.Path) -> pd.DataFrame:
    try:
        composition = json.loads(path.read_bytes())["products"][0]["composition"]
        holdings = [row["compositionCharacteristics"] for row in composition["compositionData"]]
    except (ValueError, LookupError, TypeError):
        raise invalid_file(name, path, "it has no composition, is the ISIN correct?") from None
    total = composition.get("totalNumberOfInstruments") or len(holdings)
    if len(holdings) != total:
        raise invalid_file(name, path, f"only {len(holdings)} of {total} holdings")
    df = select_columns(pd.DataFrame(holdings), _COLUMNS, name, path)
    check_total(df, name, path)
    _warn_if_old(df["date"], path)
    return df.assign(
        # Bloomberg tickers: NOVOB DC. The second part is the exchange.
        Emittententicker=df["Emittententicker"].astype("str").str.split().str[0],
        Name=df["Name"].fillna(df["currency"] + " " + df["type"]),  # EUR CASH
        Sektor=df["Sektor"].mask(df["type"].isin(["CASH", "FUTURE"]), CASH_SECTOR),
    )


def _warn_if_old(dates: pd.Series, path: pathlib.Path) -> None:
    """Amundi may answer with a composition that is months old, or the last download is long ago."""
    date = pd.to_datetime(dates, format="%Y-%m-%d", errors="coerce").max()
    if pd.notna(date) and _today() - date.date() > _MAX_AGE:
        logger.warning(
            f"{path.name}: the composition is of {date:%d.%m.%Y}, which is more than {_MAX_AGE.days} days ago"
        )
