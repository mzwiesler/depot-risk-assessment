"""The complete output of run_pipeline for one small portfolio: two iShares funds, Xtrackers, HANetf, direct positions.

Funds overlap the way real files do: tickers and names of the same share are spelled differently, some rows are cash.
"""

import pathlib
from unittest.mock import patch

import pandas as pd
import pytest

from depot_risk_assessment.main import run_pipeline

TICKER_CONFIG = {
    "ISH001": {"editor": "iShares", "url": "unused", "file_name": "ishares_1"},
    "ISH002": {"editor": "iShares", "url": "unused", "file_name": "ishares_2"},
    "XTR001": {"editor": "xtrackers", "url": "unused", "file_name": "xtrackers"},
    "HAN001": {"editor": "hanetf", "url": "unused", "file_name": "hanetf"},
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

COMPOSITIONS = {
    "ishares_1": """Fondsposition per,"30.06.2026"

Emittententicker,Name,Sektor,Anlageklasse,Marktwert,Gewichtung (%),Nominalwert,Standort,Börse,Marktwährung
NVDA,NVIDIA CORP,IT,Aktien,"5.000","50,00","5.000",Vereinigte Staaten,NASDAQ,USD
BRKB,BERKSHIRE HATHAWAY INC CLASS B,Finanzwesen,Aktien,"2.000","20,00","2.000",Vereinigte Staaten,NYSE,USD
NOVO B,NOVO NORDISK CLASS B,Gesundheitsversorgung,Aktien,"2.000","20,00","2.000",Dänemark,Kopenhagen,DKK
SAP,SAP,IT,Aktien,"1.000","10,00","1.000",Deutschland,Xetra,EUR
""",
    "ishares_2": """Fondsposition per,"30.06.2026"

Emittententicker,Name,Sektor,Anlageklasse,Marktwert,Gewichtung (%),Nominalwert,Standort,Börse,Marktwährung
NVDA,NVIDIA CORP,IT,Aktien,"6.000","60,00","6.000",Vereinigte Staaten,NASDAQ,USD
700,TENCENT HOLDINGS LTD,Kommunikation,Aktien,"3.000","30,00","3.000",China,Hong Kong Exchanges And Clearing,HKD
USD,USD CASH,Barmittel & Derivate,Geldmarkt,"1.000","10,00","1.000",Vereinigte Staaten,-,USD
""",
    "xtrackers": """,,,,,,,,,,
,,,,,,,,,,
,,,,,,,,,,
,Name,ISIN,Country,Currency,Exchange,Type of Security,Rating,Primary Listing,Industry Classification,Weighting
1,NVIDIA CORP ORD,US67066G1040,Vereinigte Staaten von Amerika,USD,NASDAQ,Aktien,-,-,Informationstechnologie,0.4
2,BERKSHIRE HATHAWAY INC CL B,US0846707026,Vereinigte Staaten von Amerika,USD,NYSE,Aktien,-,-,Finanzen,0.3
3,NOVO NORDISK A/S-B,DK0062498333,Dänemark,DKK,Kopenhagen,Aktien,-,-,Gesundheitswesen,0.2
4,HONG KONG DOLLAR,_CURRENCYHKD,-,HKD,-,Barmittel,-,-,unbekannt,0.1
""",
    "hanetf": """HANetf Fund As Of:30-06-2026,,,,,,,,
,,,,,,,,
,,,,,,,,
Security Description,Shares,Market Value (Base),Trading Currency,SEDOL/CUSIP,Exposure Country,Region,ISIN,Weight
,,,,,,,,
TENCENT HOLDINGS LTD USD0.00002,1,600,HKD,BMMV2K8,China,Asia,KYG875721634,0.6
NVIDIA CORP,1,300,USD,2379504,United States,North America,US67066G1040,0.3
CASH,100,100,USD,CASH,Cash,Cash,NONE,0.1
,,,,,,,,
""",
}

# What Yahoo knows about the ISINs above
SYMBOLS = {
    "US67066G1040": "NVDA",
    "US0846707026": "BRK-B",
    "DK0062498333": "NOVO-B.CO",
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
    ("ETF", "BRK-B", "BERKSHIRE HATHAWAY INC CL B", "Financials", "Vereinigte Staaten"): 600.0,
    ("ETF", "BRKB", "BERKSHIRE HATHAWAY INC CLASS B", "Finanzwesen", "Vereinigte Staaten"): 200.0,
    ("ETF", "CASH", "CASH", "NA", "NA"): 100.0,
    ("ETF", "HONG KONG DOLLAR", "HONG KONG DOLLAR", "NA", "NA"): 200.0,
    ("ETF", "NOVO-B", "NOVO NORDISK CLASS B", "Gesundheitsversorgung", "Dänemark"): 600.0,
    ("ETF", "NVDA", "NVIDIA CORP", "IT", "Vereinigte Staaten"): 1900.0,
    ("ETF", "SAP", "SAP", "IT", "Deutschland"): 100.0,
    ("ETF", "USD", "USD CASH", "Barmittel & Derivate", "Vereinigte Staaten"): 50.0,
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
    for name, content in COMPOSITIONS.items():
        (downloads / f"{name}.csv").write_text(content)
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
