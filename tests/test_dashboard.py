"""Tests for the dashboard: the data functions, and the page via Streamlit's AppTest."""

import io
import json
import os
import pathlib
import signal
import subprocess
import sys
import time

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from depot_risk_assessment.cli import main as cli_main
from depot_risk_assessment.dashboard_data import (
    OTHER,
    UNKNOWN,
    breakdown,
    consolidated_positions,
    filter_positions,
    positions_csv,
    read_merged,
)
from depot_risk_assessment.settings import UNRESOLVED_ETF_TYPE

DASHBOARD = pathlib.Path(__file__).parent.parent / "depot_risk_assessment" / "dashboard.py"
HEADER = "Emittententicker,Name,Sektor,Standort,Wert,Type\n"
ROWS = (
    "AAPL,Apple,IT,Vereinigte Staaten,300.0,ETF\n"
    "AAPL,Apple,NA,Vereinigte Staaten,200.0,aktie\n"
    "NA,National Bank of Canada,Finanzwesen,Kanada,400.0,aktie\n"
    "BTC,Bitcoin,NA,,100.0,krypto\n"
)


def _write(tmp_path: pathlib.Path, rows: str) -> pathlib.Path:
    path = tmp_path / "merged.csv"
    path.write_text(HEADER + rows, encoding="utf-8")
    return path


def _frame(rows: list[tuple]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=["Name", "Sektor", "Standort", "Wert", "Type"])


class TestReadMerged:
    def test_na_is_a_company_but_a_missing_label(self, tmp_path):
        df = read_merged(_write(tmp_path, ROWS + "NA,NA,NA,NA,1.0,ETF\n"))
        assert df["Name"].tolist()[2:] == ["National Bank of Canada", "Bitcoin", "NA"]
        assert df["Emittententicker"].tolist()[2] == "NA"
        assert df["Sektor"].tolist() == ["IT", UNKNOWN, "Finanzwesen", UNKNOWN, UNKNOWN]
        assert df["Standort"].tolist()[3:] == [UNKNOWN, UNKNOWN]

    def test_empty_label_columns_and_type(self, tmp_path):
        df = read_merged(_write(tmp_path, "X,Some Fund,,,1.0,\n"))
        assert df[["Sektor", "Standort", "Type"]].values.tolist() == [[UNKNOWN] * 3]
        assert df["Wert"].dtype == float


def test_filter_keeps_rows_matching_all_three_selections():
    df = _frame([("A", "IT", "USA", 1.0, "ETF"), ("B", "IT", "USA", 2.0, "aktie"), ("C", "Energie", "USA", 3.0, "ETF")])
    assert filter_positions(df, types=["ETF"], sectors=["IT", "Energie"], countries=["USA"])["Name"].tolist() == [
        "A",
        "C",
    ]
    assert filter_positions(df, types=["ETF"], sectors=[], countries=["USA"]).empty


class TestBreakdown:
    def test_sorted_by_value_with_shares(self):
        df = _frame([("A", "IT", "X", 10.0, "ETF"), ("B", "Energie", "X", 60.0, "ETF"), ("C", "IT", "X", 30.0, "ETF")])
        assert breakdown(df, "Sektor").to_dict("records") == [
            {"Sektor": "Energie", "Wert": 60.0, "Share": 60.0},
            {"Sektor": "IT", "Wert": 40.0, "Share": 40.0},
        ]

    def test_the_tail_is_one_last_row(self):
        df = _frame([(f"N{i}", f"S{i:02}", "X", float(100 - i), "ETF") for i in range(18)])
        result = breakdown(df, "Sektor")
        assert result["Sektor"].tolist() == [f"S{i:02}" for i in range(15)] + [OTHER]
        assert result["Wert"].iloc[-1] == 85 + 84 + 83
        assert result["Share"].sum() == pytest.approx(100)

    def test_no_tail_row_when_everything_fits(self):
        df = _frame([(f"N{i}", f"S{i}", "X", 1.0, "ETF") for i in range(15)])
        assert OTHER not in breakdown(df, "Sektor")["Sektor"].tolist()

    def test_negative_values_stay_in_the_total(self):
        df = _frame([("A", "IT", "X", 110.0, "ETF"), ("F", "Futures", "X", -10.0, "ETF")])
        assert breakdown(df, "Sektor")["Share"].tolist() == pytest.approx([110.0, -10.0])

    @pytest.mark.parametrize("value", [-10.0, 0.0])
    def test_no_shares_without_a_positive_total(self, value):
        df = _frame([("F", "Futures", "X", value, "ETF")])
        assert breakdown(df, "Sektor")["Share"].isna().all()


class TestConsolidatedPositions:
    def test_one_row_per_company_with_the_contributing_types(self, tmp_path):
        result = consolidated_positions(read_merged(_write(tmp_path, ROWS)))
        assert list(result.columns) == ["Name", "Sektor", "Standort", "Wert", "Share", "Types"]
        assert result.to_dict("records")[0] == {
            "Name": "Apple",
            "Sektor": "IT",
            "Standort": "Vereinigte Staaten",
            "Wert": 500.0,
            "Share": 50.0,
            "Types": "ETF, aktie",
        }
        assert result["Name"].tolist() == ["Apple", "National Bank of Canada", "Bitcoin"]

    def test_labels_come_from_the_largest_row_that_knows_them(self):
        df = _frame(
            [
                ("A", "Energie", UNKNOWN, 1.0, "aktie"),
                ("A", UNKNOWN, UNKNOWN, 9.0, "ETF"),
                ("A", "IT", UNKNOWN, 5.0, "ETF"),
            ]
        )
        result = consolidated_positions(df)
        assert result[["Sektor", "Standort", "Types"]].values.tolist() == [["IT", UNKNOWN, "ETF, aktie"]]

    def test_csv_download_can_be_read_back(self, tmp_path):
        positions = consolidated_positions(read_merged(_write(tmp_path, ROWS)))
        data = positions_csv(positions)
        assert data.startswith(b"\xef\xbb\xbf")  # so that Excel reads the umlauts
        assert b"Apple;IT;Vereinigte Staaten;500,0;50,0;" in data  # German Excel: ";" and decimal comma
        read_back = pd.read_csv(io.BytesIO(data), encoding="utf-8-sig", sep=";", decimal=",")
        pd.testing.assert_frame_equal(read_back, positions)


def _app(monkeypatch: pytest.MonkeyPatch, path: pathlib.Path) -> AppTest:
    monkeypatch.setenv("DEPOT_MERGED_PATH", str(path))
    app = AppTest.from_file(str(DASHBOARD)).run(timeout=30)
    assert not app.exception
    return app


def _bars(app: AppTest) -> list[dict]:
    """The bar charts in page order: top positions, Type, Sektor, Standort. First bar first."""
    traces = []
    for chart in app.get("plotly_chart"):
        spec = json.loads(chart.proto.spec)
        (trace,) = spec["data"]
        assert trace["type"] == "bar" and trace["orientation"] == "h"
        assert spec["layout"]["yaxis"]["autorange"] == "reversed"  # first bar on top
        traces.append(trace)
    return traces


class TestPage:
    def test_normal(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        assert [m.value for m in app.metric] == ["€1,000.00", "3", "50.0 %"]
        assert [s.value for s in app.subheader] == ["Top positions", "Type", "Sektor", "Standort", "All positions"]
        names, types, sectors, countries = _bars(app)
        assert names["y"] == ["Apple", "National Bank of Canada", "Bitcoin"]
        assert names["text"] == ["50.0 %", "40.0 %", "10.0 %"]
        assert types["y"] == ["aktie", "ETF", "krypto"]
        assert sectors["y"] == ["Finanzwesen", "IT", UNKNOWN]
        assert countries["y"] == ["Vereinigte Staaten", "Kanada", UNKNOWN]
        assert app.dataframe[0].value["Name"].tolist() == names["y"]
        assert app.get("download_button")[0].proto.label == "Download CSV"
        assert not app.info and not app.warning

    def test_unit_switch_changes_every_bar_chart(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        app.radio[0].set_value("€").run()
        assert not app.exception
        names, types, sectors, countries = _bars(app)
        assert names["text"] == ["€500", "€400", "€100"]
        assert types["text"] == ["€600", "€300", "€100"]
        assert sectors["text"] == ["€400", "€300", "€300"]
        assert countries["text"] == ["€500", "€400", "€100"]

    def test_number_of_top_positions(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        app.number_input[0].set_value(2).run()
        assert _bars(app)[0]["y"] == ["Apple", "National Bank of Canada"]

    def test_filtered(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        app.multiselect[0].set_value(["aktie"]).run()
        assert not app.exception
        assert app.metric[0].value == "€600.00"
        names, types, sectors, countries = _bars(app)
        assert names["y"] == ["National Bank of Canada", "Apple"]
        assert (types["y"], types["text"]) == (["aktie"], ["100.0 %"])
        assert sectors["y"] == ["Finanzwesen", UNKNOWN]
        assert countries["y"] == ["Kanada", "Vereinigte Staaten"]
        assert app.dataframe[0].value["Types"].tolist() == ["aktie", "aktie"]

    @pytest.mark.parametrize("filter_index", [0, 1, 2])
    def test_empty_selection(self, tmp_path, monkeypatch, filter_index):
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        app.multiselect[filter_index].set_value([]).run()
        assert not app.exception
        assert "No positions match" in app.info[0].value
        assert not app.get("plotly_chart") and not app.dataframe and not app.metric

    def test_controls_keep_their_values_while_the_selection_is_empty(self, tmp_path, monkeypatch):
        """Streamlit keeps the state of widgets it did not draw, but the browser shows their defaults again."""
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        app.radio[0].set_value("€")
        app.number_input[0].set_value(2).run()
        app.multiselect[1].set_value([]).run()
        assert not app.exception
        assert app.radio[0].value == "€"
        assert app.number_input[0].value == 2
        app.multiselect[1].set_value(["IT", "Finanzwesen"]).run()
        assert _bars(app)[0]["text"] == ["€400", "€300"]

    def test_negative_total_is_shown_in_euro(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, "F,Future,NA,NA,-20.4,ETF\n"))
        assert app.radio[0].options == ["%", "€"] and not app.radio[0].disabled
        assert _bars(app)[0]["text"] == ["-€20"]
        assert [m.value for m in app.metric] == ["-€20.40", "1", "n/a"]
        assert any("not defined without a positive total" in c.value for c in app.caption)

    def test_shares_refer_to_the_selection(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        captions = [c.value for c in app.caption]
        assert "Shares refer to the current selection." in captions
        assert not any("positive total" in c for c in captions)

    def test_long_names_are_shortened_on_the_axis_only(self, tmp_path, monkeypatch):
        names = [f"ISHARES CORE MSCI EMERGING MARKETS UCITS ETF USD ({country})" for country in ("IE", "LU")]
        rows = "".join(f"X,{name},IT,USA,{value},ETF\n" for name, value in zip(names, (300, 100), strict=True))
        app = _app(monkeypatch, _write(tmp_path, rows + "S,SAP,IT,USA,50,aktie\n"))
        spec = json.loads(app.get("plotly_chart")[0].proto.spec)
        (trace,), axis = spec["data"], spec["layout"]["yaxis"]
        assert trace["y"] == axis["tickvals"] == [*names, "SAP"]  # one bar per full name
        assert axis["ticktext"] == ["ISHARES CORE MSCI EMERGING MARKETS UCIT\u2026"] * 2 + ["SAP"]
        assert len(axis["ticktext"][0]) == 40
        assert trace["customdata"][0] == f"{names[0]}: €300 · 66.7 %"
        assert trace["hovertemplate"] == "%{customdata}<extra></extra>"

    def test_download_holds_every_position_of_the_selection(self, tmp_path, monkeypatch):
        downloaded = []
        monkeypatch.setattr(
            "depot_risk_assessment.dashboard_data.positions_csv",
            lambda positions: downloaded.append(positions["Name"].tolist()) or b"",
        )
        app = _app(monkeypatch, _write(tmp_path, ROWS))
        assert downloaded[-1] == ["Apple", "National Bank of Canada", "Bitcoin"]
        app.multiselect[0].set_value(["aktie"]).run()
        assert downloaded[-1] == ["National Bank of Canada", "Apple"]

    def test_missing_file(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, tmp_path / "missing.csv")
        assert "depot-risk run" in app.error[0].value

    def test_the_default_file_is_the_one_the_pipeline_writes(self, monkeypatch):
        monkeypatch.delenv("DEPOT_MERGED_PATH", raising=False)
        monkeypatch.setattr("depot_risk_assessment.settings.OUTPUT_PATH", pathlib.Path("elsewhere/merged.csv"))
        app = AppTest.from_file(str(DASHBOARD)).run(timeout=30)
        assert "`elsewhere/merged.csv`" in app.error[0].value

    def test_a_new_file_is_read_again(self, tmp_path, monkeypatch):
        path = _write(tmp_path, ROWS)
        app = _app(monkeypatch, path)
        _write(tmp_path, "X,Some Fund,IT,USA,1.0,ETF\n")
        os.utime(path, (path.stat().st_atime, path.stat().st_mtime + 1))
        app.run()
        assert app.metric[0].value == "€1.00"

    def test_uses_the_shared_unresolved_type(self, tmp_path, monkeypatch):
        monkeypatch.setattr("depot_risk_assessment.settings.UNRESOLVED_ETF_TYPE", "marker type")
        app = _app(monkeypatch, _write(tmp_path, "X,SOME FUND,IT,USA,1.0,marker type\n"))
        assert any("SOME FUND" in w.value for w in app.warning)

    def test_unresolved_warning_survives_the_filter(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, ROWS + f"X,SOME FUND,IT,USA,1.0,{UNRESOLVED_ETF_TYPE}\n"))
        app.multiselect[0].set_value([]).run()
        assert "SOME FUND" in app.warning[0].value

    def test_completely_empty_label_columns_are_unknown(self, tmp_path, monkeypatch):
        app = _app(monkeypatch, _write(tmp_path, "X,SOME FUND,NA,NA,1.0,ETF\n"))
        assert app.multiselect[1].options == [UNKNOWN]


def test_the_dashboard_command_is_local_and_ends_with_ctrl_c(tmp_path):
    """The real command with a real signal to its process group, which is what a terminal sends."""
    log = tmp_path / "log.txt"
    command = [sys.executable, "-m", "depot_risk_assessment", "dashboard", "--output", str(_write(tmp_path, ROWS))]
    with log.open("w") as file:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            env={**os.environ, "STREAMLIT_SERVER_HEADLESS": "true"},  # opens no browser
        )
    try:
        deadline = time.monotonic() + 60
        while "URL:" not in log.read_text() and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        time.sleep(0.5)  # the rest of the output
        os.killpg(process.pid, signal.SIGINT)
        exit_code = process.wait(30)
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
    output = log.read_text()
    assert exit_code == 0, output
    assert "Traceback" not in output
    # Streamlit prints a "Network URL" if other computers can open the page
    assert "http://localhost:" in output and "Network URL" not in output


@pytest.mark.parametrize("path", ["missing.csv", "."])
def test_the_dashboard_command_needs_a_file(tmp_path, capsys, monkeypatch, path):
    monkeypatch.setattr("subprocess.call", lambda *args, **kwargs: 0)  # does not start Streamlit
    with pytest.raises(SystemExit) as exit_info:
        cli_main(["dashboard", "--output", str(tmp_path / path)])
    assert exit_info.value.code == 1
    assert "depot-risk process" in capsys.readouterr().err
