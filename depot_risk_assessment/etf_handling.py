import logging
import pathlib

import pandas as pd

from depot_risk_assessment.providers import get_provider, to_holdings
from depot_risk_assessment.ticker_config import EtfSource
from depot_risk_assessment.validation import validate_value_balance

logger = logging.getLogger(__name__)


def composition_path(wkn: str, source: EtfSource, folder: pathlib.Path) -> pathlib.Path:
    return folder / f"{wkn}{get_provider(source.provider).suffix}"


def load_etf_holdings(
    etf_config: dict[str, EtfSource], folder: pathlib.Path, depot: pd.DataFrame
) -> list[pd.DataFrame]:
    """Read the composition of each ETF in etf_config, scaled to the value of the ETF in the depot (HOLDING_COLUMNS)."""
    etfs = []
    for wkn, source in etf_config.items():
        path = composition_path(wkn, source, folder)
        if not path.exists():
            raise FileNotFoundError(
                f"Composition file for {wkn} ({source.provider}) not found at {path}. Run `depot-risk download` first."
            )
        value = depot.loc[depot["wkn"] == wkn, "Wert"].sum()  # may be held in several rows (e.g. two brokers)
        holdings = to_holdings(get_provider(source.provider).read(path), value)
        validate_value_balance(holdings["Wert"].sum(), value, context=f"the composition of {wkn} ({path})")
        logger.info(f"{wkn} ({source.provider}): €{value:,.2f} in {len(holdings)} holdings")
        etfs.append(holdings)
    return etfs
