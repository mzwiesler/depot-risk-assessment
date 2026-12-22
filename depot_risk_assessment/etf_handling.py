import logging
import pathlib
from dataclasses import dataclass

import pandas as pd

from depot_risk_assessment.providers import get_provider
from depot_risk_assessment.validation import validate_value_balance

logger = logging.getLogger(__name__)


@dataclass
class TickerConfig:
    """Configuration for ETF ticker downloads."""

    wkn: str
    editor: str
    url: str | None
    file_name: str

    def file_path(self, folder: pathlib.Path) -> pathlib.Path:
        return folder / f"{self.file_name}.csv"


def load_etf_holdings(
    etf_config: dict[str, dict[str, str]], folder: pathlib.Path, depot: pd.DataFrame
) -> list[pd.DataFrame]:
    """Read the composition of each ETF in etf_config, scaled to the value of the ETF in the depot (HOLDING_COLUMNS)."""
    etfs = []
    for wkn, entry in etf_config.items():
        config = TickerConfig(wkn=wkn, **entry)
        path = config.file_path(folder)
        if not path.exists():
            raise FileNotFoundError(
                f"Composition file for {wkn} ({config.editor}) not found at {path}. Run `depot-risk download` first."
            )
        value = depot.loc[depot["wkn"] == wkn, "Wert"].sum()  # may be held in several rows (e.g. two brokers)
        provider = get_provider(config.editor)
        holdings = provider.normalize(provider.read(path), value)
        validate_value_balance(holdings["Wert"].sum(), value, context=f"the composition of {wkn} ({path})")
        logger.info(f"{wkn} ({config.editor}): €{value:,.2f} in {len(holdings)} holdings")
        etfs.append(holdings)
    return etfs
