"""Tests that every provider's file becomes the same holdings schema."""

import pathlib

import pandas as pd
import pytest

from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.etf_handling import load_etf_holdings
from depot_risk_assessment.providers import get_provider, to_holdings
from depot_risk_assessment.schemas import HOLDING_COLUMNS
from depot_risk_assessment.validation import PipelineValidationError

APPLE = "US0378331005"
MICROSOFT = "US5949181045"

# Every file lists Apple (60 %), Microsoft (30 %), cash (10 %), a holding with weight 0 and one without a weight.
FILES = {
    "amundi": "skip\n" * 19
    + ",Name,ISIN,Anlageklasse,Gewichtung,Land,Sektor\n"
    + f"0,Apple Inc,{APPLE},Aktie,0.6,United States,Informationstechnologie\n"
    + f"1,Microsoft Corp,{MICROSOFT},Aktie,0.3,United States,Informationstechnologie\n"
    + "2,,,Barmittel,0.1,,\n"
    + "3,Zero Corp,US0000000002,Aktie,0,United States,Energie\n"
    + "4,Unweighted Corp,US0000000003,Aktie,,United States,Energie\n",
    "invesco": "skip\n" * 5
    + "Full name,Weight,ISIN\n"
    + f"Apple Inc USD0.00001,60,{APPLE}\n"
    + f"Microsoft Corp USD0.00000625,30,{MICROSOFT}\n"
    + "Cash,10,\n"
    + "Zero Corp,0,US0000000002\n"
    + "Unweighted Corp,,US0000000003\n",
    "hanetf": "skip\n" * 3
    + "Security Description,Trading Currency,Exposure Country,ISIN,Weight\n"
    + ",,,,\n"
    + f"Apple Inc USD0.00001,USD,United States,{APPLE},0.6\n"
    + f"Microsoft Corp,USD,United States,{MICROSOFT},0.3\n"
    + "Cash,USD,Cash,NONE,0.1\n"
    + "Zero Corp,USD,United States,US0000000002,0\n"
    + "Unweighted Corp,USD,United States,US0000000003,\n",
    "xtrackers": "skip\n" * 3
    + ",Name,ISIN,Country,Industry Classification,Weighting\n"
    + f"1,Apple Inc,{APPLE},Vereinigte Staaten von Amerika,Informationstechnologie,0.6\n"
    + f"2,Microsoft Corp,{MICROSOFT},Vereinigte Staaten von Amerika,Informationstechnologie,0.3\n"
    + "3,Cash,_CURRENCYUSD,-,unbekannt,0.1\n"
    + "4,Zero Corp,US0000000002,Jersey,Energie,0\n"
    + "5,Unweighted Corp,US0000000003,Jersey,Energie,N/A\n",
    "iShares": "skip\n" * 2
    + "Emittententicker,Name,Sektor,Gewichtung (%),Standort,Marktwährung\n"
    + 'AAPL,Apple Inc,IT,"60,00",Vereinigte Staaten,USD\n'
    + 'MSFT,Microsoft Corp,IT,"30,00",Vereinigte Staaten,USD\n'
    + 'USD,Cash,Barmittel & Derivate,"10,00",-,USD\n'
    + 'ZERO,Zero Corp,Energie,"0,00",Jersey,USD\n'
    + "NONE,Unweighted Corp,Energie,,Jersey,USD\n",
}

USA = "Vereinigte Staaten"
EXPECTED = {
    "amundi": [
        (APPLE, None, "Apple Inc", "IT", USA, 600.0),
        (MICROSOFT, None, "Microsoft Corp", "IT", USA, 300.0),
        (None, None, "Barmittel", None, None, 100.0),
    ],
    "invesco": [
        (APPLE, None, "Apple Inc", None, None, 600.0),
        (MICROSOFT, None, "Microsoft Corp", None, None, 300.0),
        (None, None, "Cash", None, None, 100.0),
    ],
    "hanetf": [
        (APPLE, None, "Apple Inc", None, USA, 600.0),
        (MICROSOFT, None, "Microsoft Corp", None, USA, 300.0),
        (None, None, "Cash", None, None, 100.0),
    ],
    "xtrackers": [
        (APPLE, None, "Apple Inc", "IT", USA, 600.0),
        (MICROSOFT, None, "Microsoft Corp", "IT", USA, 300.0),
        (None, None, "Cash", None, None, 100.0),
    ],
    "iShares": [
        (None, "AAPL", "Apple Inc", "IT", USA, 600.0),
        (None, "MSFT", "Microsoft Corp", "IT", USA, 300.0),
        (None, "USD", "Cash", "Barmittel & Derivate", None, 100.0),
    ],
}


def _rows(holdings: pd.DataFrame) -> list[tuple]:
    """The rows as tuples, with None for missing labels and the value rounded against float noise."""
    labels = holdings[HOLDING_COLUMNS[:-1]].astype(object).where(holdings[HOLDING_COLUMNS[:-1]].notna(), None)
    return [(*row, round(wert, 9)) for row, wert in zip(labels.values.tolist(), holdings["Wert"], strict=True)]


@pytest.mark.parametrize("editor", FILES)
def test_normalize(tmp_path, editor):
    path = tmp_path / "composition.csv"
    path.write_text(FILES[editor])
    provider = get_provider(editor)
    holdings = provider.normalize(provider.read(path), 1000.0)
    assert list(holdings.columns) == HOLDING_COLUMNS
    assert _rows(holdings) == EXPECTED[editor]


def _composition(**columns: list) -> pd.DataFrame:
    return pd.DataFrame({"Name": ["A", "B"], "ISIN": [APPLE, MICROSOFT], "Gewichtung": [1.0, 3.0], **columns})


def test_weights_of_any_scale_are_scaled_to_the_value():
    assert to_holdings(_composition(), 1000.0)["Wert"].tolist() == [250.0, 750.0]


def test_a_negative_weight_stays():
    assert to_holdings(_composition(Gewichtung=[1.01, -0.01]), 1000.0)["Wert"].tolist() == pytest.approx([1010, -10])


def test_holdings_are_not_rounded():
    n = 588
    composition = pd.DataFrame({"Name": [f"N{i}" for i in range(n)], "ISIN": None, "Gewichtung": range(1, n + 1)})
    assert to_holdings(composition, 1000.0)["Wert"].sum() == pytest.approx(1000.0, abs=1e-9)


@pytest.mark.parametrize("raw", ["NONE", "_CURRENCYHKD", "Cash", "-", "", None])
def test_a_value_that_is_no_isin_is_missing(raw):
    assert to_holdings(_composition(ISIN=[raw, MICROSOFT]), 1.0)["ISIN"].isna().tolist() == [True, False]


def test_isins_are_normalized():
    assert to_holdings(_composition(ISIN=[" us0378331005", MICROSOFT]), 1.0)["ISIN"].tolist() == [APPLE, MICROSOFT]


def test_a_holding_without_name_is_called_by_its_ticker_or_isin():
    composition = pd.DataFrame(
        {
            "Name": [None, "-", ""],
            "Emittententicker": ["AAA", "-", None],
            "ISIN": [None, APPLE, None],
            "Gewichtung": 1.0,
        }
    )
    assert to_holdings(composition, 3.0)["Name"].tolist() == ["AAA", APPLE, "Unbekannt"]


def test_a_numeric_ticker_column_stays_readable():
    tickers = to_holdings(_composition(Emittententicker=[700.0, None]), 1.0)["Emittententicker"]
    assert tickers.tolist()[0] == "700"
    assert tickers.isna().tolist() == [False, True]


def test_a_file_without_any_identifier_fails():
    with pytest.raises(DepotRiskError, match="neither"):
        to_holdings(_composition().drop(columns="ISIN"), 1.0)


@pytest.mark.parametrize("editor", ["invesco", "hanetf"])
def test_par_value_is_cut_off_but_a_currency_name_is_kept(editor):
    composition = pd.DataFrame(
        {"n": ["ACME INC USD0.001", "USD CASH", "FUSDA CORP"], "ISIN": [APPLE, None, MICROSOFT], "Weight": 1.0}
    ).rename(columns={"n": {"invesco": "Full name", "hanetf": "Security Description"}[editor]})
    names = get_provider(editor).normalize(composition, 3.0)["Name"]
    assert names.tolist() == ["ACME INC", "USD CASH", "FUSDA CORP"]


def _load(folder: pathlib.Path, content: str, values: list[float]) -> list[pd.DataFrame]:
    (folder / "fund.csv").write_text(content)
    config = {"XTR001": {"editor": "xtrackers", "url": "unused", "file_name": "fund"}}
    return load_etf_holdings(config, folder, pd.DataFrame({"wkn": "XTR001", "Wert": values}))


def test_an_etf_held_in_two_rows_is_loaded_once_with_the_sum(tmp_path):
    (holdings,) = _load(tmp_path, FILES["xtrackers"], [600.0, 400.0])
    assert _rows(holdings) == EXPECTED["xtrackers"]


@pytest.mark.parametrize("rows", ["", "A,,0\n"])
def test_a_composition_without_weights_fails_and_names_the_etf(tmp_path, rows):
    with pytest.raises(PipelineValidationError, match="XTR001"):
        _load(tmp_path, "skip\n" * 3 + "Name,ISIN,Weighting\n" + rows, [1000.0])
