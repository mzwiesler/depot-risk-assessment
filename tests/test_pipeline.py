"""End-to-end tests for run_pipeline with network calls mocked out."""

import pathlib
from unittest.mock import patch

import pandas as pd
import pytest
from yfinance.exceptions import YFRateLimitError

from depot_risk_assessment.cli import main as cli_main
from depot_risk_assessment.depot import held_positions, read_depot, resolve_eval_date, split_etfs
from depot_risk_assessment.main import run_pipeline, single_positions
from depot_risk_assessment.schemas import OUTPUT_COLUMNS
from depot_risk_assessment.settings import UNRESOLVED_ETF_TYPE
from depot_risk_assessment.validation import PipelineValidationError

TICKER_CONFIG = {
    "XTR001": {"editor": "xtrackers", "url": "unused", "file_name": "xtrackers_fund"},
    "ISH001": {"editor": "iShares", "url": "unused", "file_name": "ishares_fund"},
    "NOTHELD": {"editor": "iShares", "url": "unused", "file_name": "not_downloaded"},
}

PRICES = {
    "XTR.DE": {"Price": 100.0, "Sektor": None, "Standort": None},
    "ISH.DE": {"Price": 50.0, "Sektor": None, "Standort": None},
    "UNCONF.DE": {"Price": 10.0, "Sektor": None, "Standort": None},
    "SAP.DE": {"Price": 150.0, "Sektor": "Technology", "Standort": "Germany"},
    "GOLD.DE": {"Price": 80.0, "Sektor": None, "Standort": None},
    "ETH-EUR": {"Price": 50000.0, "Sektor": None, "Standort": None},
}


def _fake_infos(tickers: list[str]) -> pd.DataFrame:
    return pd.DataFrame([PRICES[t] for t in tickers], columns=["Price", "Sektor", "Standort"])


@pytest.fixture
def workspace(tmp_path: pathlib.Path) -> dict[str, pathlib.Path]:
    depot = tmp_path / "depot.csv"
    depot.write_text(
        "wkn;ticker;info;type;01.01.2026;01.07.2026\n"
        "XTR001;XTR.DE;Xtrackers Fund;etf;5;10\n"
        "ISH001;ISH.DE;iShares Fund;etf;;20\n"
        "UNCONF;UNCONF.DE;Unconfigured ETF;etf;;30\n"
        "716460;SAP.DE;SAP SE;aktie;;2\n"
        "GOLD;GOLD.DE;Physical Gold ETC;etc;;5\n"
        "ETH;ETH-EUR;Ethereum;krypto;;0.01\n"
        "SOLD;SOLD.DE;Sold Position;aktie;3;\n"
    )
    downloads = tmp_path / "downloads"
    downloads.mkdir()
    (downloads / "xtrackers_fund.csv").write_text(
        "skip1\nskip2\nskip3\nName,Weighting,ISIN\nApple Inc,60.0,US0378331005\nMicrosoft Corp,40.0,US5949181045\n"
    )
    (downloads / "ishares_fund.csv").write_text(
        "skip1\nskip2\n"
        "Emittententicker,Name,Gewichtung (%),Sektor,Standort,Marktwährung\n"
        'NVDA,Nvidia Corp,"70,0",IT,Vereinigte Staaten,USD\n'
        'TSM,Taiwan Semiconductor,"30,0",IT,Taiwan,USD\n'
    )
    isin_cache = tmp_path / "isin_information.csv"
    isin_cache.write_text(
        "ISIN,Symbol,Sektor,Standort,Name\n"
        "US0378331005,AAPL,Technology,United States,Apple Inc\n"
        "US5949181045,MSFT,Technology,United States,Microsoft Corp\n"
    )
    return {"depot": depot, "downloads": downloads, "isin_cache": isin_cache, "output": tmp_path / "out.csv"}


def _run(workspace: dict[str, pathlib.Path], **kwargs: object) -> pd.DataFrame:
    with (
        patch("depot_risk_assessment.depot.get_infos_for", side_effect=_fake_infos),
        patch("depot_risk_assessment.merge.get_infos_from_yahoo", return_value=pd.DataFrame()),
    ):
        return run_pipeline(
            TICKER_CONFIG,
            depot_path=workspace["depot"],
            isin_cache_path=workspace["isin_cache"],
            downloads_dir=workspace["downloads"],
            output_path=workspace["output"],
            **kwargs,
        )


class TestRunPipeline:
    def test_total_value_matches_depot(self, workspace):
        result = _run(workspace)
        # 10*100 + 20*50 + 30*10 + 2*150 + 5*80 + 0.01*50000
        assert result["Wert"].sum() == pytest.approx(3500.0, abs=1.0)

    def test_writes_output_csv(self, workspace):
        _run(workspace)
        written = pd.read_csv(workspace["output"])
        assert {"Emittententicker", "Name", "Sektor", "Standort", "Wert", "Type"} <= set(written.columns)

    def test_every_row_has_a_type(self, workspace):
        result = _run(workspace)
        assert result["Type"].notna().all()
        assert {"ETF", "aktie", "etc", "krypto", UNRESOLVED_ETF_TYPE} == set(result["Type"])

    def test_etfs_are_looked_through(self, workspace):
        result = _run(workspace)
        etf_names = set(result.loc[result["Type"] == "ETF", "Name"].str.upper())
        assert {"APPLE INC", "MICROSOFT CORP", "NVIDIA CORP", "TAIWAN SEMICONDUCTOR"} <= etf_names

    def test_sold_position_is_ignored(self, workspace):
        result = _run(workspace)
        assert "SOLD" not in result["Emittententicker"].tolist()

    def test_unconfigured_etf_kept_as_single_position(self, workspace):
        result = _run(workspace)
        unresolved = result[result["Type"] == UNRESOLVED_ETF_TYPE]
        assert unresolved["Wert"].sum() == pytest.approx(300.0)

    def test_strict_fails_on_unconfigured_etf(self, workspace):
        with pytest.raises(PipelineValidationError, match="UNCONF"):
            _run(workspace, strict=True)

    def test_older_eval_date(self, workspace):
        # On 01.01.2026 only the xtrackers ETF (5 * 100) and the sold stock (3 * price) were held.
        PRICES["SOLD.DE"] = {"Price": 20.0, "Sektor": None, "Standort": None}
        try:
            result = _run(workspace, eval_date="01.01.2026")
        finally:
            del PRICES["SOLD.DE"]
        assert result["Wert"].sum() == pytest.approx(560.0, abs=1.0)

    def test_missing_isin_cache_is_created(self, workspace):
        workspace["isin_cache"].unlink()
        _run(workspace)
        assert workspace["isin_cache"].exists()

    def test_missing_composition_file_has_helpful_error(self, workspace):
        (workspace["downloads"] / "ishares_fund.csv").unlink()
        with pytest.raises(FileNotFoundError, match="depot-risk download"):
            _run(workspace)

    def test_missing_price_fails_loudly(self, workspace):
        with (
            patch.dict(PRICES, {"SAP.DE": {"Price": float("nan"), "Sektor": None, "Standort": None}}),
            pytest.raises(PipelineValidationError, match=r"SAP\.DE"),
        ):
            _run(workspace)

    def test_total_is_kept_to_the_cent_for_uneven_weights(self, workspace):
        rows = "".join(f"HOLDING {i},{1 + i % 7},\n" for i in range(588))
        (workspace["downloads"] / "xtrackers_fund.csv").write_text("skip\n" * 3 + "Name,Weighting,ISIN\n" + rows)
        assert _run(workspace)["Wert"].sum() == pytest.approx(3500.0, abs=1e-6)

    @pytest.mark.parametrize("sector", ["Technology", "Industrials"])
    def test_direct_stock_and_the_same_stock_in_an_etf_have_one_name(self, workspace, sector):
        """Yahoo and the fund may disagree on the sector, and spell the ticker differently."""
        (workspace["downloads"] / "ishares_fund.csv").write_text(
            "skip1\nskip2\n"
            "Emittententicker,Name,Gewichtung (%),Sektor,Standort,Marktwährung\n"
            'SAP.,SAP SE (XETRA),"70,0",IT,Deutschland,EUR\nSAP,SAP PLC,"30,0",IT,Irland,EUR\n'
        )
        with patch.dict(PRICES, {"SAP.DE": {"Price": 150.0, "Sektor": sector, "Standort": "Germany"}}):
            result = _run(workspace)
        assert result.loc[result["Name"] == "SAP SE (XETRA)", "Type"].tolist() == ["ETF", "aktie"]
        assert (result["Name"] == "SAP PLC").sum() == 1

    def test_only_direct_positions(self, workspace):
        workspace["depot"].write_text("wkn;ticker;info;type;01.07.2026\n716460;SAP.DE;SAP SE;aktie;2\n")
        result = _run(workspace)
        assert result.to_dict("records") == [
            {
                "Emittententicker": "SAP",
                "Name": "SAP SE",
                "Sektor": "IT",
                "Standort": "Deutschland",
                "Wert": 300.0,
                "Type": "aktie",
            }
        ]
        assert result["Wert"].dtype == float

    def test_only_an_etf(self, workspace):
        workspace["depot"].write_text("wkn;ticker;info;type;01.07.2026\nXTR001;XTR.DE;Fund;etf;1\n")
        assert _run(workspace)["Type"].tolist() == ["ETF", "ETF"]


USA = "Vereinigte Staaten"


class TestCompanyNames:
    """The dashboard adds up by name: one name per company, and different names for different companies."""

    def _names(self, workspace, etf_rows: list[tuple], direct: dict[str, tuple]) -> dict[str, float]:
        """Value per name for an iShares fund (1000 EUR) and direct stocks {ticker: (info, value, sector, country)}."""
        rows = "".join(f'{t},{n},"{w}",{s},{c},USD\n' for t, n, s, c, w in etf_rows)
        (workspace["downloads"] / "ishares_fund.csv").write_text(
            "skip1\nskip2\nEmittententicker,Name,Gewichtung (%),Sektor,Standort,Marktwährung\n" + rows
        )
        stocks = "".join(f"W{i};{ticker};{info[0]};aktie;1\n" for i, (ticker, info) in enumerate(direct.items()))
        workspace["depot"].write_text("wkn;ticker;info;type;01.07.2026\nISH001;ISH.DE;iShares Fund;etf;20\n" + stocks)
        prices = {t: dict(zip(["Price", "Sektor", "Standort"], info[1:], strict=True)) for t, info in direct.items()}
        with patch.dict(PRICES, prices):
            result = _run(workspace)
        assert result["Wert"].sum() == pytest.approx(1000 + sum(info[1] for info in direct.values()))
        return result.groupby("Name")["Wert"].sum().round(6).to_dict()

    def test_a_xetra_symbol_that_is_the_ticker_of_another_company(self, workspace):
        """BAC.DE is Verizon and GIS.DE is Gilead, but BAC is Bank of America and GIS is General Mills."""
        names = self._names(
            workspace,
            [
                ("BAC", "BANK OF AMERICA CORP", "Finanzwesen", USA, "25,0"),
                ("GIS", "GENERAL MILLS INC", "Nichtzyklische Konsumgüter", USA, "75,0"),
            ],
            {
                "BAC.DE": ("Verizon Communications", 4000.0, "Communication Services", "United States"),
                "GIS.DE": ("Gilead Sciences", 4500.0, "Healthcare", "United States"),
            },
        )
        assert names == {
            "BANK OF AMERICA CORP": 250.0,
            "GENERAL MILLS INC": 750.0,
            "VERIZON COMMUNICATIONS": 4000.0,
            "GILEAD SCIENCES": 4500.0,
        }

    def test_companies_with_the_same_name_get_their_country(self, workspace):
        names = self._names(
            workspace,
            [("EQT", "EQT", "Finanzwesen", "Schweden", "60,0"), ("EQT", "EQT", "Energie", USA, "40,0")],
            {"EQT.ST": ("EQT AB", 500.0, "Financial Services", "Sweden")},
        )
        assert names == {"EQT (Schweden)": 1100.0, "EQT (Vereinigte Staaten)": 400.0}

    def test_a_direct_stock_named_like_another_company_gets_its_country(self, workspace):
        names = self._names(
            workspace,
            [("EQT", "EQT", "Energie", USA, "100,0")],
            {"EQT.ST": ("Eqt", 500.0, "Financial Services", "Sweden")},
        )
        assert names == {"EQT (Vereinigte Staaten)": 1000.0, "EQT (Schweden)": 500.0}

    def test_one_company_with_two_tickers_shares_the_name(self, workspace):
        names = self._names(
            workspace,
            [("AAPL", "Apple Inc", "IT", USA, "100,0")],
            {"APC.DE": ("Apple Inc", 500.0, "Technology", "United States")},
        )
        assert names == {"Apple Inc": 1500.0}


def test_single_positions():
    depot = pd.DataFrame(
        {
            "wkn": ["A", "B", "C", "D"],
            "type": ["krypto", "etf", "aktie", "etf"],
            "info": ["Bitcoin", "Looked Through", "Apple Inc", "Unresolved Fund"],
            "ticker": ["BTC-USD", "LOOK.DE", "AAPL.DE", "FUND.DE"],
            "Wert": [1.0, 2.0, 3.0, 4.0],
            "Standort": [None, None, "United States", None],
            "Sektor": [None, None, "Informationstechnologie", None],
        }
    )
    result = single_positions(depot, ["D"])
    assert list(result.columns) == OUTPUT_COLUMNS
    assert result.astype(object).where(result.notna(), None).values.tolist() == [
        ["BTC-USD", "BITCOIN", None, None, 1.0, "krypto"],
        ["AAPL", "APPLE INC", "IT", "Vereinigte Staaten", 3.0, "aktie"],
        ["FUND", "UNRESOLVED FUND", None, None, 4.0, UNRESOLVED_ETF_TYPE],
    ]


class TestDepotHelpers:
    def test_eval_date_defaults_to_latest_filled_column(self, workspace):
        depot = read_depot(workspace["depot"])
        assert resolve_eval_date(depot) == "01.07.2026"

    def test_unknown_eval_date_lists_available(self, workspace):
        depot = read_depot(workspace["depot"])
        with pytest.raises(PipelineValidationError, match=r"01\.07\.2026"):
            resolve_eval_date(depot, "31.12.2030")

    def test_split_etfs(self, workspace):
        depot = held_positions(read_depot(workspace["depot"]), "01.07.2026")
        configured, unconfigured = split_etfs(depot, TICKER_CONFIG)
        assert set(configured) == {"XTR001", "ISH001"}
        assert unconfigured == ["UNCONF"]


def _write_depot(tmp_path: pathlib.Path, quantity: str) -> pathlib.Path:
    path = tmp_path / "quantities.csv"
    path.write_text(f"wkn;ticker;info;type;01.01.2026\nABC123;A.DE;A;aktie;{quantity}\n")
    return path


class TestQuantities:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [("0,5", 0.5), ("1.234,5", 1234.5), ("0.5", 0.5), ("12", 12.0), (" 3 ", 3.0)],
    )
    def test_accepted_formats(self, tmp_path, raw, expected):
        depot = read_depot(_write_depot(tmp_path, raw))
        assert held_positions(depot, "01.01.2026")["01.01.2026"].tolist() == [expected]

    @pytest.mark.parametrize("raw", ["", "  "])
    def test_empty_means_not_held(self, tmp_path, raw):
        depot = read_depot(_write_depot(tmp_path, raw))
        assert held_positions(depot, "01.01.2026").empty

    @pytest.mark.parametrize("raw", ["ten", "n/a", "NA", "nan", "1,234.5", "1.234.567", "1,2,3"])
    def test_other_text_fails_naming_wkn_column_and_value(self, tmp_path, raw):
        depot = read_depot(_write_depot(tmp_path, raw))
        with pytest.raises(PipelineValidationError) as error:
            held_positions(depot, "01.01.2026")
        assert all(part in str(error.value) for part in ["ABC123", "01.01.2026", repr(raw)])

    def test_column_left_empty_is_not_picked_as_eval_date(self, tmp_path):
        path = tmp_path / "depot.csv"
        path.write_text("wkn;ticker;info;type;01.01.2026;01.07.2026\nABC123;A.DE;A;aktie;1;\n")
        assert resolve_eval_date(read_depot(path)) == "01.01.2026"


class TestSameWknInTwoRows:
    def test_etf_is_looked_through_with_the_summed_value(self, workspace):
        with workspace["depot"].open("a") as depot:
            depot.write("XTR001;XTR.DE;Xtrackers Fund at second broker;etf;;5\n")
        result = _run(workspace)
        # 3500 from the fixture plus 5 * 100
        assert result["Wert"].sum() == pytest.approx(4000.0, abs=1.0)
        apple = result.loc[result["Name"].str.upper() == "APPLE INC", "Wert"]
        assert apple.sum() == pytest.approx(900.0)


class TestCli:
    @pytest.mark.parametrize(
        ("found", "exit_code", "output"),
        [
            (
                {
                    "ISIN1": {"symbol": "AAA", "shortname": "Alpha AG", "exchDisp": "XETRA"},
                    "Two Words": {"symbol": "B"},
                },
                0,
                "ISIN1: AAA (Alpha AG, XETRA)\nTwo Words: B\n",
            ),
            ({"ISIN1": {"symbol": "AAA", "longname": "Alpha AG"}}, 1, "ISIN1: AAA (Alpha AG)\nTwo Words: not found\n"),
        ],
    )
    def test_lookup_prints_one_line_per_query(self, capsys, found, exit_code, output):
        with (
            patch("depot_risk_assessment.finance_data.search_quote", side_effect=found.get),
            pytest.raises(SystemExit) as exit_info,
        ):
            cli_main(["lookup", "ISIN1", "Two Words"])
        assert exit_info.value.code == exit_code
        assert capsys.readouterr().out == output

    @pytest.mark.parametrize("wkn", ["716460", "A142N1", "basf11"])
    def test_lookup_does_not_search_wkns(self, capsys, wkn):
        with (
            patch("depot_risk_assessment.finance_data.search_quote") as search,
            pytest.raises(SystemExit) as exit_info,
        ):
            cli_main(["lookup", wkn])
        assert exit_info.value.code == 1
        search.assert_not_called()
        hint = "not found (Yahoo does not know WKNs, use the ISIN or the name)"
        assert capsys.readouterr().out == f"{wkn}: {hint}\n"

    def test_lookup_searches_a_six_letter_name(self, capsys):
        with (
            patch("depot_risk_assessment.finance_data.search_quote", return_value={"symbol": "SIE.DE"}),
            pytest.raises(SystemExit) as exit_info,
        ):
            cli_main(["lookup", "Nvidia"])
        assert exit_info.value.code == 0

    def test_lookup_reports_rate_limiting_without_traceback(self, capsys):
        with (
            patch("depot_risk_assessment.finance_data.yf.Search", side_effect=YFRateLimitError()),
            pytest.raises(SystemExit) as exit_info,
        ):
            cli_main(["lookup", "SAP SE"])
        assert exit_info.value.code == 1
        err = capsys.readouterr().err
        assert "rate limiting" in err and "Traceback" not in err

    def test_check_is_offline_and_succeeds(self, workspace, capsys):
        with pytest.raises(SystemExit) as exit_info:
            cli_main(["check", "--depot", str(workspace["depot"]), "--downloads", str(workspace["downloads"])])
        assert exit_info.value.code == 0
        out = capsys.readouterr().out
        assert "UNCONF" in out and "no entry in ticker_config.py" in out

    def test_missing_depot_exits_with_error(self, tmp_path):
        with pytest.raises(SystemExit) as exit_info:
            cli_main(["process", "--depot", str(tmp_path / "missing.csv")])
        assert exit_info.value.code == 1


def test_dashboard_renders_pipeline_output(workspace, monkeypatch):
    from streamlit.testing.v1 import AppTest

    _run(workspace)
    monkeypatch.setenv("DEPOT_MERGED_PATH", str(workspace["output"]))
    dashboard = pathlib.Path(__file__).parent.parent / "depot_risk_assessment" / "dashboard.py"
    app = AppTest.from_file(str(dashboard)).run(timeout=30)
    assert not app.exception
    assert app.metric[0].value == "€3,500.00"
    assert any("Unconfigured ETF".upper() in w.value for w in app.warning)


def test_dashboard_uses_the_shared_unresolved_type(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest

    output = tmp_path / "merged.csv"
    output.write_text("Emittententicker,Name,Sektor,Standort,Wert,Type\nX,SOME FUND,IT,USA,1.0,marker type\n")
    monkeypatch.setattr("depot_risk_assessment.settings.UNRESOLVED_ETF_TYPE", "marker type")
    monkeypatch.setenv("DEPOT_MERGED_PATH", str(output))
    dashboard = pathlib.Path(__file__).parent.parent / "depot_risk_assessment" / "dashboard.py"
    app = AppTest.from_file(str(dashboard)).run(timeout=30)
    assert not app.exception
    assert any("SOME FUND" in w.value for w in app.warning)


def test_dashboard_shows_completely_empty_label_columns_as_unknown(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest

    output = tmp_path / "merged.csv"
    output.write_text("Emittententicker,Name,Sektor,Standort,Wert,Type\nX,SOME FUND,NA,NA,1.0,ETF\n")
    monkeypatch.setenv("DEPOT_MERGED_PATH", str(output))
    dashboard = pathlib.Path(__file__).parent.parent / "depot_risk_assessment" / "dashboard.py"
    app = AppTest.from_file(str(dashboard)).run(timeout=30)
    assert not app.exception
    assert app.multiselect[1].options == ["Unbekannt"]
