import pkgutil

import pandas as pd
import pytest

import depot_risk_assessment


def pytest_configure(config: pytest.Config) -> None:
    """Turn warnings raised by this package into errors.

    Done here because the module part of a pytest warning filter is matched literally, so a single entry in
    pyproject.toml would not cover the submodules. "__main__" is the dashboard script as run by Streamlit.
    """
    modules = pkgutil.walk_packages(depot_risk_assessment.__path__, "depot_risk_assessment.")
    for name in ["depot_risk_assessment", "__main__", *(module.name for module in modules)]:
        config.addinivalue_line("filterwarnings", f"error:::{name}")


@pytest.fixture
def sector_mapping():
    return {"Technology": "Technologie", "Healthcare": "Gesundheit", "Energy": "Energie"}


@pytest.fixture
def minimal_holdings_df():
    return pd.DataFrame(
        {
            "Name": ["Apple Inc", "Microsoft Corp"],
            "ISIN": ["US0378331005", "US5949181045"],
            "Sektor": ["Technologie", "Technologie"],
            "Standort": ["United States", "United States"],
            "Gewichtung": [60.0, 40.0],
            "Wert": [600.0, 400.0],
        }
    )
