import logging
import pathlib

import pandas as pd

from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.providers import get_provider, to_holdings
from depot_risk_assessment.ticker_config import EtfSource
from depot_risk_assessment.validation import validate_value_balance

logger = logging.getLogger(__name__)


def composition_path(wkn: str, source: EtfSource, folder: pathlib.Path) -> pathlib.Path:
    return folder / f"{wkn}{get_provider(source.provider).suffix}"


def read_compositions(etf_config: dict[str, EtfSource], folder: pathlib.Path) -> dict[str, pd.DataFrame]:
    """Read the composition file of each ETF in etf_config; the result is what Provider.read() returns, by WKN."""
    compositions = {}
    for wkn, source in etf_config.items():
        path = composition_path(wkn, source, folder)
        way_out = f"Run `depot-risk download`, or remove {wkn} from ticker_config.py to keep it as a single position."
        if not path.exists():
            raise FileNotFoundError(f"Composition file for {wkn} ({source.provider}) not found at {path}. {way_out}")
        try:
            compositions[wkn] = get_provider(source.provider).read(path)
        except DepotRiskError as e:
            raise DepotRiskError(f"{e}. {way_out}") from e
    return compositions


def scale_compositions(compositions: dict[str, pd.DataFrame], depot: pd.DataFrame) -> list[pd.DataFrame]:
    """Scale each composition to the value of the ETF in the depot. Returns HOLDING_COLUMNS."""
    etfs = []
    for wkn, composition in compositions.items():
        value = depot.loc[depot["wkn"] == wkn, "Wert"].sum()  # may be held in several rows (e.g. two brokers)
        holdings = to_holdings(composition, value)
        validate_value_balance(holdings["Wert"].sum(), value, context=f"the composition of {wkn}")
        logger.info(f"{wkn}: €{value:,.2f} in {len(holdings)} holdings")
        etfs.append(holdings)
    return etfs
