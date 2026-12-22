import pathlib

import pandas as pd

from depot_risk_assessment.labels import CASH_SECTOR
from depot_risk_assessment.providers._files import invalid_file, read_csv, to_numbers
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
    "Market Value": "Gewichtung",
    "Weight (%)": "Weight (%)",  # rounded to whole percent, so it only serves as a check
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
    _check_market_values(df, path)
    return df.assign(Sektor=df["Sektor"].mask(df["Asset Class"].isin(_NO_SECURITIES), CASH_SECTOR))


def _check_market_values(df: pd.DataFrame, path: pathlib.Path) -> None:
    """Raise if the share of a holding in the market value is not its weight, apart from the rounding.

    That is how a total row and missing or wrong market values are noticed. Known limit: if only small holdings at the
    end of the file are missing, the shares of the other ones hardly change, and nothing is noticed.
    """
    shares = df["Gewichtung"] / df["Gewichtung"].sum() * 100
    weights = to_numbers(df["Weight (%)"], name, path)
    difference = (shares - weights).abs()
    if difference.max() > 0.51:  # 0.5 by rounding; at most 0.4998 in real files
        row = difference.idxmax()
        raise invalid_file(
            name,
            path,
            f"{df['Name'][row]} has {shares[row]:.1f} % of the market value, but a weight of {weights[row]:.0f} %, "
            "so holdings are missing or wrong",
        )
