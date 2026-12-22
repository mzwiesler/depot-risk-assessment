"""The complete output of run_pipeline for one small portfolio: two iShares funds, Xtrackers, HANetf, direct positions.

Funds overlap the way real files do: tickers and names of the same share are spelled differently, some rows are cash.
"""

import pathlib
from unittest.mock import patch

import pandas as pd
import pytest

from depot_risk_assessment.main import run_pipeline
from depot_risk_assessment.ticker_config import EtfSource
from tests.compositions import write_hanetf, write_ishares, write_xtrackers

TICKER_CONFIG = {
    "ISH001": EtfSource("iShares", "unused"),
    "ISH002": EtfSource("iShares", "unused"),
    "XTR001": EtfSource("xtrackers", "unused"),
    "HAN001": EtfSource("hanetf", "unused"),
}

DEPOT = """wkn;ticker;info;type;01.07.2026
ISH001;ISH1.DE;iShares Fund 1;etf;10
ISH002;ISH2.DE;iShares Fund 2;etf;5
XTR001;XTR.DE;Xtrackers Fund;etf;20
HAN001;HAN.DE;HANetf Fund;etf;10
716460;SAP.DE;SAP SE;aktie;2
A0S9GB;4GLD.DE;Xetra-Gold;etc;4
ETH;ETH-EUR;Ethereum;krypto;0,1
"""

# Price in EUR, sector and country as reported by Yahoo
YAHOO_PRICES = {
    "ISH1.DE": (100.0, None, None),
    "ISH2.DE": (100.0, None, None),
    "XTR.DE": (100.0, None, None),
    "HAN.DE": (100.0, None, None),
    "SAP.DE": (150.0, "Technology", "Germany"),
    "4GLD.DE": (100.0, None, None),
    "ETH-EUR": (3000.0, None, None),
}

NVIDIA, BERKSHIRE, NOVO = "US67066G1040", "US0846707026", "DK0062498333"
USA, XTRACKERS_USA = "Vereinigte Staaten", "Vereinigte Staaten von Amerika"
CASH = "Barmittel & Derivate"


def _write_compositions(folder: pathlib.Path) -> None:
    write_ishares(
        folder / "ISH001.csv",
        ("NVDA", "NVIDIA CORP", "IT", "Aktien", 5000, USA),
        ("BRKB", "BERKSHIRE HATHAWAY INC CLASS B", "Finanzwesen", "Aktien", 2000, USA),
        ("NOVO B", "NOVO NORDISK CLASS B", "Gesundheitsversorgung", "Aktien", 2000, "Dänemark"),
        ("SAP", "SAP", "IT", "Aktien", 1000, "Deutschland"),
    )
    write_ishares(
        folder / "ISH002.csv",
        ("NVDA", "NVIDIA CORP", "IT", "Aktien", 6000, USA),
        ("700", "TENCENT HOLDINGS LTD", "Kommunikation", "Aktien", 3000, "China"),
        ("USD", "USD CASH", CASH, "Geldmarkt", 1000, USA),
    )
    write_xtrackers(
        folder / "XTR001.xlsx",
        ("NVIDIA CORP ORD", NVIDIA, XTRACKERS_USA, "Aktien", "Informationstechnologie", 0.4),
        ("BERKSHIRE HATHAWAY INC CL B", BERKSHIRE, XTRACKERS_USA, "Aktien", "Finanzen", 0.3),
        ("NOVO NORDISK A/S-B", NOVO, "Dänemark", "Aktien", "Gesundheitswesen", 0.2),
        ("HONG KONG DOLLAR", "_CURRENCYHKD", "Hong Kong", "Cash", "unbekannt", 0.1),
    )
    write_hanetf(
        folder / "HAN001.xlsx",
        ("TENCENT HOLDINGS LTD USD0.00002", "China", "KYG875721634", 0.6),
        ("NVIDIA CORP", "United States", NVIDIA, 0.3),
        ("CASH", "Cash", "NONE", 0.1),
    )


# What Yahoo knows about the ISINs above
SYMBOLS = {
    NVIDIA: "NVDA",
    BERKSHIRE: "BRK-B",
    NOVO: "NOVO-B.CO",
    "KYG875721634": "0700.HK",
}
TICKER_INFOS = {
    "NVDA": {"sector": "Technology", "country": "United States"},
    "BRK-B": {"sector": "Financial Services", "country": "United States"},
    "NOVO-B.CO": {"sector": "Healthcare", "country": "Denmark"},
    "0700.HK": {"sector": "Communication Services", "country": "China"},
}

# (Type, ticker, name, sector, country) -> value in EUR
EXPECTED = {
    ("ETF", "0700", "TENCENT HOLDINGS LTD", "Kommunikation", "China"): 750.0,
    ("ETF", "BRK-B", "BERKSHIRE HATHAWAY INC CL B", "Finanzwesen", "Vereinigte Staaten"): 800.0,
    ("ETF", "CASH", "CASH", CASH, "NA"): 100.0,
    ("ETF", "HONG KONG DOLLAR", "HONG KONG DOLLAR", CASH, "NA"): 200.0,
    ("ETF", "NOVO-B", "NOVO NORDISK A/S-B", "Gesundheitsversorgung", "Dänemark"): 600.0,
    ("ETF", "NVDA", "NVIDIA CORP ORD", "IT", "Vereinigte Staaten"): 1900.0,
    ("ETF", "SAP", "SAP", "IT", "Deutschland"): 100.0,
    ("ETF", "USD CASH", "USD CASH", CASH, "NA"): 50.0,
    ("aktie", "SAP", "SAP", "IT", "Deutschland"): 300.0,
    ("etc", "4GLD", "XETRA-GOLD", "NA", "NA"): 400.0,
    ("krypto", "ETH-EUR", "ETHEREUM", "NA", "NA"): 300.0,
}


def _prices(tickers: list[str]) -> pd.DataFrame:
    return pd.DataFrame([YAHOO_PRICES[t] for t in tickers], columns=["Price", "Sektor", "Standort"])


@pytest.fixture
def output(tmp_path: pathlib.Path) -> pd.DataFrame:
    (tmp_path / "depot.csv").write_text(DEPOT)
    downloads = tmp_path / "downloads"
    downloads.mkdir()
    _write_compositions(downloads)
    with (
        patch("depot_risk_assessment.depot.get_infos_for", side_effect=_prices),
        patch("depot_risk_assessment.isin_cache.search_symbol", side_effect=SYMBOLS.get),
        patch("depot_risk_assessment.isin_cache.get_ticker_info", side_effect=TICKER_INFOS.get),
    ):
        run_pipeline(
            TICKER_CONFIG,
            depot_path=tmp_path / "depot.csv",
            isin_cache_path=tmp_path / "isin.csv",
            downloads_dir=downloads,
            output_path=tmp_path / "merged.csv",
        )
    return pd.read_csv(tmp_path / "merged.csv", dtype=str, keep_default_na=False)


def test_portfolio_output(output):
    rows = output.set_index(["Type", "Emittententicker", "Name", "Sektor", "Standort"])["Wert"].astype(float)
    assert rows.index.is_unique
    assert rows.to_dict() == pytest.approx(EXPECTED)
