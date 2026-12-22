"""End-to-end tests for run_pipeline with network calls mocked out."""

import logging
import pathlib
from unittest.mock import patch

import pandas as pd
import pytest
from yfinance.exceptions import YFRateLimitError

from depot_risk_assessment.cli import main as cli_main
from depot_risk_assessment.dashboard_data import UNKNOWN, read_merged
from depot_risk_assessment.depot import held_positions, read_depot, resolve_eval_date, split_etfs
from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.finance_data import RateLimitError
from depot_risk_assessment.main import run_pipeline, single_positions
from depot_risk_assessment.schemas import OUTPUT_COLUMNS
from depot_risk_assessment.settings import UNRESOLVED_ETF_TYPE
from depot_risk_assessment.ticker_config import EtfSource, ticker_config
from depot_risk_assessment.validation import PipelineValidationError
from tests.compositions import write_amundi, write_ishares, write_xtrackers

TICKER_CONFIG = {
    "XTR001": EtfSource("xtrackers", "unused"),
    "ISH001": EtfSource("iShares", "unused"),
    "AMU001": EtfSource("amundi", "not held in most tests"),
}

USA = "Vereinigte Staaten"
APPLE, MICROSOFT = "US0378331005", "US5949181045"

PRICES = {
    "XTR.DE": {"Price": 100.0, "Sektor": None, "Standort": None},
    "ISH.DE": {"Price": 50.0, "Sektor": None, "Standort": None},
    "AMU.DE": {"Price": 100.0, "Sektor": None, "Standort": None},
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
    write_xtrackers(
        downloads / "XTR001.xlsx",
        ("Apple Inc", "US0378331005", "-", "Aktien", "unbekannt", 0.6),
        ("Microsoft Corp", "US5949181045", "-", "Aktien", "unbekannt", 0.4),
    )
    write_ishares(
        downloads / "ISH001.csv",
        ("NVDA", "Nvidia Corp", "IT", "Aktien", 70, USA),
        ("TSM", "Taiwan Semiconductor", "IT", "Aktien", 30, "Taiwan"),
    )
    isin_cache = tmp_path / "isin_information.csv"
    isin_cache.write_text(
        "ISIN,Symbol,Sektor,Standort,Name\n"
        "US0378331005,AAPL,Technology,United States,Apple Inc\n"
        "US5949181045,MSFT,Technology,United States,Microsoft Corp\n"
    )
    return {"depot": depot, "downloads": downloads, "isin_cache": isin_cache, "output": tmp_path / "out.csv"}


def _run(workspace: dict[str, pathlib.Path], search=lambda query: None, **kwargs: object) -> pd.DataFrame:
    """Run the pipeline; search answers the Yahoo search for an ISIN or a name with a symbol or None."""
    with (
        patch("depot_risk_assessment.depot.get_infos_for", side_effect=_fake_infos),
        patch("depot_risk_assessment.isin_cache.search_symbol", side_effect=search),
        patch("depot_risk_assessment.isin_cache.get_ticker_info", return_value={}),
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
        (workspace["downloads"] / "ISH001.csv").unlink()
        with pytest.raises(FileNotFoundError, match="depot-risk download"):
            _run(workspace)

    @pytest.mark.parametrize("content", [None, "<html></html>"], ids=["missing", "invalid"])
    def test_composition_files_are_checked_before_the_prices(self, workspace, content):
        path = workspace["downloads"] / "ISH001.csv"
        path.unlink()
        if content:
            path.write_text(content)
        with (
            patch("depot_risk_assessment.depot.get_infos_for") as prices,
            pytest.raises((DepotRiskError, FileNotFoundError), match=r"ISH001\.csv"),
        ):
            run_pipeline(TICKER_CONFIG, depot_path=workspace["depot"], downloads_dir=workspace["downloads"])
        prices.assert_not_called()

    def test_missing_price_fails_loudly(self, workspace):
        with (
            patch.dict(PRICES, {"SAP.DE": {"Price": float("nan"), "Sektor": None, "Standort": None}}),
            pytest.raises(PipelineValidationError, match=r"SAP\.DE"),
        ):
            _run(workspace)

    def test_total_is_kept_to_the_cent_for_uneven_weights(self, workspace):
        rows = [(f"HOLDING {i}", None, "-", "Aktien", "unbekannt", (1 + i % 7) / 2352) for i in range(588)]
        write_xtrackers(workspace["downloads"] / "XTR001.xlsx", *rows)
        assert _run(workspace)["Wert"].sum() == pytest.approx(3500.0, abs=1e-6)

    @pytest.mark.parametrize("sector", ["Technology", "Industrials"])
    def test_direct_stock_and_the_same_stock_in_an_etf_have_one_name(self, workspace, sector):
        """Yahoo and the fund may disagree on the sector, and spell the ticker differently."""
        write_ishares(
            workspace["downloads"] / "ISH001.csv",
            ("SAP.", "SAP SE (XETRA)", "IT", "Aktien", 70, "Deutschland"),
            ("SAP", "SAP PLC", "IT", "Aktien", 30, "Irland"),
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

    @pytest.mark.parametrize(
        ("row", "expected"),
        [
            ("GOLD;GOLD.DE;Physical Gold ETC;etc;1", ("GOLD", "PHYSICAL GOLD ETC", 80.0, "etc")),
            ("ETH;ETH-EUR;Ethereum;krypto;0,01", ("ETH-EUR", "ETHEREUM", 500.0, "krypto")),
            ("UNCONF;UNCONF.DE;Unconfigured;etf;2", ("UNCONF", "UNCONFIGURED", 20.0, UNRESOLVED_ETF_TYPE)),
        ],
        ids=["etc", "coin", "unconfigured etf"],
    )
    def test_no_position_has_a_country(self, workspace, row, expected):
        workspace["depot"].write_text(f"wkn;ticker;info;type;01.07.2026\n{row}\n")
        _run(workspace)
        ticker, name, value, kind = expected
        assert read_merged(workspace["output"]).values.tolist() == [[ticker, name, UNKNOWN, UNKNOWN, value, kind]]

    def test_only_an_etf(self, workspace):
        workspace["depot"].write_text("wkn;ticker;info;type;01.07.2026\nXTR001;XTR.DE;Fund;etf;1\n")
        assert _run(workspace)["Type"].tolist() == ["ETF", "ETF"]


def _search_failing_for(names: dict[str, Exception]):
    """A Yahoo search without results that raises for some ISINs."""

    def search(query: str) -> None:
        if query in names:
            raise names[query]

    return search


class TestUnansweredLookups:
    """XTR001 has two holdings without a ticker: Apple (600 EUR) is looked up first, then Microsoft (400 EUR)."""

    @pytest.fixture(autouse=True)
    def no_cache(self, workspace):
        workspace["isin_cache"].unlink()

    @pytest.mark.parametrize(
        ("failing", "number", "value"),
        [
            ({APPLE: RateLimitError("refused")}, 2, "€1,000.00"),
            ({MICROSOFT: RateLimitError("refused")}, 1, "€400.00"),
            ({APPLE: DepotRiskError("broken answer")}, 1, "€600.00"),
        ],
        ids=["all refused", "refused after the first", "one failed"],
    )
    def test_the_last_line_of_the_log_says_what_is_missing(self, workspace, caplog, failing, number, value):
        with caplog.at_level(logging.INFO):
            _run(workspace, search=_search_failing_for(failing))
        last = caplog.records[-1]
        assert last.levelname == "WARNING"
        assert all(part in last.getMessage() for part in [f"{number} holding", value, "twice", "`depot-risk process`"])

    def test_no_result_is_an_answer(self, workspace, caplog):
        with caplog.at_level(logging.INFO):
            _run(workspace)
        assert not [r for r in caplog.records if "looked up on Yahoo" in r.getMessage()]
        assert caplog.records[-1].levelname == "INFO"

    def test_ctrl_c_keeps_the_answers_so_far(self, workspace):
        with pytest.raises(KeyboardInterrupt):
            _run(workspace, search=_search_failing_for({MICROSOFT: KeyboardInterrupt()}))
        assert pd.read_csv(workspace["isin_cache"])["ISIN"].tolist() == [APPLE]
        assert not workspace["output"].exists()


class TestCompanyNames:
    """The dashboard adds up by name: one name per company, and different names for different companies."""

    def _names(self, workspace, etf_rows: list[tuple], direct: dict[str, tuple]) -> dict[str, float]:
        """Value per name for an iShares fund (1000 EUR) and direct stocks {ticker: (info, value, sector, country)}."""
        rows = [(ticker, name, sector, "Aktien", weight, country) for ticker, name, sector, country, weight in etf_rows]
        write_ishares(workspace["downloads"] / "ISH001.csv", *rows)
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
                ("BAC", "BANK OF AMERICA CORP", "Finanzwesen", USA, 25),
                ("GIS", "GENERAL MILLS INC", "Nichtzyklische Konsumgüter", USA, 75),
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
            [("EQT", "EQT", "Finanzwesen", "Schweden", 60), ("EQT", "EQT", "Energie", USA, 40)],
            {"EQT.ST": ("EQT AB", 500.0, "Financial Services", "Sweden")},
        )
        assert names == {"EQT (Schweden)": 1100.0, "EQT (Vereinigte Staaten)": 400.0}

    def test_a_direct_stock_named_like_another_company_gets_its_country(self, workspace):
        names = self._names(
            workspace,
            [("EQT", "EQT", "Energie", USA, 100)],
            {"EQT.ST": ("Eqt", 500.0, "Financial Services", "Sweden")},
        )
        assert names == {"EQT (Vereinigte Staaten)": 1000.0, "EQT (Schweden)": 500.0}

    def test_one_company_with_two_tickers_shares_the_name(self, workspace):
        names = self._names(
            workspace,
            [("AAPL", "Apple Inc", "IT", USA, 100)],
            {"APC.DE": ("Apple Inc", 500.0, "Technology", "United States")},
        )
        assert names == {"Apple Inc": 1500.0}

    @pytest.mark.parametrize("country", ["Switzerland", "United States"])
    def test_a_country_after_the_name_of_a_direct_stock_is_logged(self, workspace, caplog, country):
        """Real case: iShares has Garmin as a consumer company in the USA, Yahoo as an IT company in Switzerland."""
        with caplog.at_level(logging.INFO):
            names = self._names(
                workspace,
                [("GRMN", "GARMIN LTD", "Zyklische Konsumgüter", USA, 100)],
                {"GRMN": ("Garmin Ltd", 500.0, "Technology", country), "SAP.DE": ("SAP SE", 1.0, "IT", "Germany")},
            )
        messages = [r.getMessage() for r in caplog.records if "depot.csv" in r.getMessage()]
        if country == "United States":  # what the user is told to write into depot.csv
            assert names == {"GARMIN LTD": 1500.0, "SAP SE": 1.0}
            assert messages == []
        else:
            assert names == {"GARMIN LTD (Vereinigte Staaten)": 1000.0, "GARMIN LTD (Schweiz)": 500.0, "SAP SE": 1.0}
            assert len(messages) == 1
            assert "['GARMIN LTD (Schweiz)']" in messages[0]

    def test_a_country_after_names_that_only_funds_have_is_not_logged(self, workspace, caplog):
        with caplog.at_level(logging.INFO):
            self._names(
                workspace, [("EQT", "EQT", "Finanzwesen", "Schweden", 60), ("EQT", "EQT", "Energie", USA, 40)], {}
            )
        assert "depot.csv" not in caplog.text

    def test_a_currency_position_of_a_fund_is_not_added_to_a_company(self, workspace):
        """COP is the ticker of ConocoPhillips, and in iShares files also the one of the Colombian peso."""
        write_amundi(
            workspace["downloads"] / "AMU001.json",
            ("EQUITY_ORDINARY", "COP UN", "US20825C1045", "CONOCOPHILLIPS", 1.0, "USD", "Energy", "United States"),
        )
        write_ishares(
            workspace["downloads"] / "ISH001.csv",
            ("COP", "COP/USD", "Barmittel & Derivate", "FX", 40, USA),
            ("COP", "CONOCO", "Energie", "Aktien", 60, USA),
        )
        workspace["depot"].write_text(
            "wkn;ticker;info;type;01.07.2026\nISH001;ISH.DE;A;etf;20\nAMU001;AMU.DE;B;etf;10\n"
        )
        result = _run(workspace)
        rows = result.astype(object).where(result.notna(), None).values.tolist()
        assert rows == [
            ["COP", "CONOCOPHILLIPS", "Energie", USA, 1600.0, "ETF"],
            ["COP/USD", "COP/USD", "Barmittel & Derivate", None, 400.0, "ETF"],
        ]

    def test_fund_tickers_of_several_parts_are_one_company(self, workspace):
        write_amundi(
            workspace["downloads"] / "AMU001.json",
            ("EQUITY_ORDINARY", "NOVOB DC", "DK0062498333", "NOVO NORDISK A/S-B", 0.6, "DKK", "Health Care", "Denmark"),
            ("EQUITY_ORDINARY", "BT/A LN", "GB0030913577", "BT GROUP PLC", 0.4, "GBP", "Communication Services", "UK"),
        )
        write_ishares(
            workspace["downloads"] / "ISH001.csv",
            ("NOVO B", "NOVO NORDISK CLASS B", "Gesundheitsversorgung", "Aktien", 30, "Dänemark"),
            ("BT.A", "BT GROUP", "Kommunikation", "Aktien", 70, "Vereinigtes Königreich"),
        )
        workspace["depot"].write_text(
            "wkn;ticker;info;type;01.07.2026\nISH001;ISH.DE;A;etf;20\nAMU001;AMU.DE;B;etf;10\n"
        )
        result = _run(workspace)
        assert result.set_index("Name")["Wert"].to_dict() == pytest.approx(
            {"NOVO NORDISK A/S-B": 900.0, "BT GROUP": 1100.0}
        )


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

    def test_check_shows_which_composition_files_are_there(self, tmp_path, capsys):
        """A file with the name of an earlier version is not one of them."""
        depot = tmp_path / "depot.csv"
        depot.write_text("wkn;ticker;info;type;01.07.2026\nA2DVB9;2B7K.DE;SRI;etf;1\nA2JSDC;ECLM.DE;EU;etf;1\n")
        (tmp_path / "A2DVB9.csv").write_text("x")
        (tmp_path / "Fondszusammensetzung_Amundi MSCI Europe.csv").write_text("x")
        with pytest.raises(SystemExit):
            cli_main(["check", "--depot", str(depot), "--downloads", str(tmp_path)])
        out = capsys.readouterr().out
        assert "A2DVB9.csv ready" in out
        assert "A2JSDC.json missing" in out
        assert "Next step: depot-risk download" in out

    def test_ctrl_c_exits_with_130_and_one_line(self, tmp_path, capsys):
        with (
            patch("depot_risk_assessment.main.run_pipeline", side_effect=KeyboardInterrupt),
            pytest.raises(SystemExit) as exit_info,
        ):
            cli_main(["process"])
        assert exit_info.value.code == 130
        err = capsys.readouterr().err
        assert err.count("\n") == 1 and "Interrupted" in err

    def test_missing_depot_exits_with_error(self, tmp_path):
        with pytest.raises(SystemExit) as exit_info:
            cli_main(["process", "--depot", str(tmp_path / "missing.csv")])
        assert exit_info.value.code == 1


def test_the_example_depot_needs_no_chrome():
    """The quickstart uses it: every ETF is looked through, and none is from Invesco."""
    depot = read_depot(pathlib.Path(__file__).parent.parent / "data" / "depot.example.csv")
    configured, unconfigured = split_etfs(held_positions(depot, resolve_eval_date(depot)), ticker_config)
    assert unconfigured == []
    assert configured and "invesco" not in {source.provider for source in configured.values()}


def test_dashboard_renders_pipeline_output(workspace, monkeypatch):
    from streamlit.testing.v1 import AppTest

    _run(workspace)
    monkeypatch.setenv("DEPOT_MERGED_PATH", str(workspace["output"]))
    dashboard = pathlib.Path(__file__).parent.parent / "depot_risk_assessment" / "dashboard.py"
    app = AppTest.from_file(str(dashboard)).run(timeout=30)
    assert not app.exception
    assert app.metric[0].value == "€3,500.00"
    assert any("Unconfigured ETF".upper() in w.value for w in app.warning)
