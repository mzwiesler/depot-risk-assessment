import pathlib

import pandas as pd

from depot_risk_assessment.labels import CASH_SECTOR
from depot_risk_assessment.providers._files import read_csv
from depot_risk_assessment.providers._http import fetch

name = "iShares"
suffix = ".csv"

_URL = (
    "https://www.ishares.com/varnish-api/blk-one01-product-data/product-data/api/v1/get-fund-document"
    "?appType=PRODUCT_PAGE&appSubType=ISHARES&targetSite=de-ishares-v2&locale=de_DE&userType=individual"
    "&component=holdings&portfolioId="
)

_COLUMNS = {
    "Ticker": "Emittententicker",
    "Name": "Name",
    "Sector": "Sektor",
    "Asset Class": "Asset Class",
    "Market Value": "Gewichtung",  # "Weight (%)" is rounded to whole percent
    "Location": "Standort",
}

# A list of what is no security fails safer than a list of securities: that would silently turn a new kind of share into
# cash. A new kind of cash that is missing here is a small position, and iShares gives it the cash sector anyway.
_NO_SECURITIES = ["Geldmarkt", "Money Market", "Cash Collateral and Margins", "FX", "Futures"]


def download(source_id: str, target: pathlib.Path) -> None:
    """source_id: the portfolio id, which is the number in the address of the product page."""
    target.write_bytes(fetch(_URL + source_id))


def read(path: pathlib.Path) -> pd.DataFrame:
    df = read_csv(path, _COLUMNS, name)
    return df.assign(Sektor=df["Sektor"].mask(df["Asset Class"].isin(_NO_SECURITIES), CASH_SECTOR))
