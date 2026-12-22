"""Tests that unusable input (depot file, settings, downloaded files) is reported instead of misread."""

import logging
import pathlib
from unittest.mock import patch

import pandas as pd
import pytest

from depot_risk_assessment.cli import main as cli_main
from depot_risk_assessment.depot import enrich_with_market_data, held_positions, read_depot
from depot_risk_assessment.download_main import download_compositions
from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.finance_data import get_info_for
from depot_risk_assessment.main import load_isin_cache, run_pipeline, save_isin_cache
from depot_risk_assessment.validation import PipelineValidationError

HEADER = "wkn;ticker;info;type;01.01.2026\n"


def _depot(tmp_path: pathlib.Path, content: str, encoding: str = "utf-8") -> pathlib.Path:
    path = tmp_path / "depot.csv"
    path.write_bytes(content.encode(encoding))
    return path


def _held(tmp_path: pathlib.Path, content: str, encoding: str = "utf-8"):
    return held_positions(read_depot(_depot(tmp_path, content, encoding)), "01.01.2026")


@pytest.mark.parametrize("raw", ["1.234", "10.000", "-1.234", "+2.500"])
def test_ambiguous_quantity_fails(tmp_path, raw):
    with pytest.raises(PipelineValidationError) as error:
        _held(tmp_path, HEADER + f"ABC123;A.DE;A;aktie;{raw}\n")
    message = str(error.value)
    assert all(part in message for part in ["ambiguous", "ABC123", "01.01.2026", repr(raw)])


def _two_dates(tmp_path: pathlib.Path, rows: list[tuple[str, str]]):
    """held_positions on 01.07.2026 for a depot with one row per (01.01. quantity, 01.07. quantity)."""
    content = "wkn;ticker;info;type;01.01.2026;01.07.2026\n" + "".join(
        f"W{i};A.DE;A;aktie;{old};{new}\n" for i, (old, new) in enumerate(rows)
    )
    return held_positions(read_depot(_depot(tmp_path, content)), "01.07.2026")


def test_decimal_dot_proven_by_the_file_is_read_as_decimal(tmp_path):
    held = _two_dates(tmp_path, [("", "9.9999999"), ("", "99.99"), ("", "999.999"), ("", "1.234")])
    assert held["01.07.2026"].tolist() == [9.9999999, 99.99, 999.999, 1.234]


def test_dot_read_as_decimal_is_logged_once_with_the_wkns(tmp_path, caplog):
    with caplog.at_level(logging.INFO, logger="depot_risk_assessment.depot"):
        _two_dates(tmp_path, [("", "207.123"), ("", "99.99"), ("", "1.000")])
    messages = [r.getMessage() for r in caplog.records if "decimal" in r.getMessage()]
    assert len(messages) == 1
    assert "['W0', 'W2']" in messages[0]


@pytest.mark.parametrize("proof", ["12.34", "1.2345", "0.5", "0.123"])
def test_decimal_dot_may_be_proven_by_another_date_column(tmp_path, proof):
    assert _two_dates(tmp_path, [(proof, "1.234")])["01.07.2026"].tolist() == [1.234]


@pytest.mark.parametrize(
    "rows",
    [
        [("", "1.234")],
        [("12", "1.234"), ("3", "7")],
        [("0,5", "1.234")],
        [("0,5", "1.234"), ("12.34", "1")],
        [("1234.567", "1.234")],
    ],
)
def test_dot_followed_by_three_digits_without_proof_raises(tmp_path, rows):
    with pytest.raises(PipelineValidationError, match="ambiguous"):
        _two_dates(tmp_path, rows)


@pytest.mark.parametrize("raw", ["0.123", "0.5", "1.23", "1.2345", "12"])
def test_unambiguous_quantity_passes(tmp_path, raw):
    assert _held(tmp_path, HEADER + f"ABC123;A.DE;A;aktie;{raw}\n")["01.01.2026"].tolist() == [float(raw)]


@pytest.mark.parametrize("raw", ["-1", "-0,5"])
def test_negative_quantity_fails(tmp_path, raw):
    with pytest.raises(PipelineValidationError, match="ABC123"):
        _held(tmp_path, HEADER + f"ABC123;A.DE;A;aktie;{raw}\n")


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "cp1252"])
def test_depot_encodings(tmp_path, encoding):
    held = _held(tmp_path, HEADER + "ABC123;A.DE;Münchener Rück;aktie;1\n", encoding)
    assert held["info"].tolist() == ["Münchener Rück"]
    assert held["wkn"].tolist() == ["ABC123"]


@pytest.mark.parametrize("content", [b"", b"\x81\x8d\x8f"])
def test_unreadable_depot_names_the_path(tmp_path, content):
    path = tmp_path / "depot.csv"
    path.write_bytes(content)
    with pytest.raises(PipelineValidationError, match=r"depot\.csv"):
        read_depot(path)


def test_trailing_separator_on_every_row_does_not_shift_columns(tmp_path):
    held = _held(tmp_path, HEADER + "ABC123;A.DE;A;aktie;2;\nDEF456;B.DE;B;etc;3;\n")
    assert held[["wkn", "ticker", "type", "01.01.2026"]].values.tolist() == [
        ["ABC123", "A.DE", "aktie", 2.0],
        ["DEF456", "B.DE", "etc", 3.0],
    ]


@pytest.mark.parametrize(
    ("rows", "line"),
    [
        ("ABC123;A.DE;A;B;aktie;1\n", 2),
        ("ABC123;A.DE;A;aktie;1\nDEF456;B.DE;B;C;aktie;1\n", 3),
    ],
)
def test_unquoted_separator_in_info_names_file_and_line(tmp_path, rows, line):
    with pytest.raises(PipelineValidationError, match=rf"depot\.csv.*Expected 5 fields in line {line}, saw 6"):
        read_depot(_depot(tmp_path, HEADER + rows))


def test_unterminated_quote_names_the_file(tmp_path):
    with pytest.raises(PipelineValidationError, match=r"depot\.csv.*line|depot\.csv.*row"):
        read_depot(_depot(tmp_path, HEADER + 'ABC123;A.DE;"A;aktie;1\n'))


@pytest.mark.parametrize("other_type", ["aktie", ""])
def test_held_row_without_type_fails(tmp_path, other_type):
    with pytest.raises(PipelineValidationError, match="NOTYPE"):
        _held(tmp_path, HEADER + f"ABC123;A.DE;A;{other_type};\nNOTYPE;B.DE;B; ;1\n")


def test_check_reports_blank_type_column(tmp_path, capsys):
    with pytest.raises(SystemExit) as exit_info:
        cli_main(["check", "--depot", str(_depot(tmp_path, HEADER + "NOTYPE;B.DE;B;;1\n"))])
    assert exit_info.value.code == 1


def test_blank_rows_are_dropped(tmp_path):
    depot = read_depot(_depot(tmp_path, HEADER + "ABC123;A.DE;A;aktie;1\n;;;;\n;;;;\n"))
    assert depot["wkn"].tolist() == ["ABC123"]


@pytest.mark.parametrize("info", ["", "  "])
def test_empty_info_falls_back_to_ticker(tmp_path, info):
    assert _held(tmp_path, HEADER + f"ABC123;A.DE;{info};aktie;1\n")["info"].tolist() == ["A.DE"]


def test_date_like_header_is_warned_about(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        read_depot(_depot(tmp_path, "wkn;ticker;info;type;01.01.2026;01.07.26\nABC123;A.DE;A;aktie;1;2\n"))
    assert "'01.07.26'" in caplog.text


def test_missing_exchange_rate_names_the_currency():
    with (
        patch(
            "depot_risk_assessment.finance_data.get_ticker_info",
            return_value={"regularMarketPrice": 1.0, "currency": "XYZ"},
        ),
        patch("depot_risk_assessment.finance_data.yf.Ticker") as ticker,
        pytest.raises(DepotRiskError, match=r"exchange rate.*XYZ"),
    ):
        ticker.return_value.get_info.return_value = {}
        get_info_for("A.DE")


def test_isin_cache_parent_is_created(tmp_path):
    path = tmp_path / "new" / "cache.csv"
    save_isin_cache(pd.DataFrame(columns=["ISIN"]), path)
    assert path.exists()


def test_nothing_held_fails_before_any_lookup(tmp_path):
    depot = _depot(tmp_path, HEADER + "ABC123;A.DE;A;aktie;0\n")
    output = tmp_path / "out.csv"
    with (
        patch("depot_risk_assessment.depot.get_infos_for") as lookup,
        pytest.raises(PipelineValidationError, match=r"01\.01\.2026"),
    ):
        run_pipeline({}, depot_path=depot, output_path=output, isin_cache_path=tmp_path / "isin.csv")
    lookup.assert_not_called()
    assert not output.exists()


def test_downloads_path_that_is_a_file_fails_cleanly(tmp_path):
    target = tmp_path / "downloads"
    target.write_text("x")
    with pytest.raises(DepotRiskError, match="not a directory") as error:
        download_compositions({}, target)
    assert "\n" not in str(error.value)


@pytest.mark.parametrize(
    ("content", "reason"),
    [("", "No columns"), ("Symbol,Sektor,Standort\nAAPL,,\n", "ISIN"), ("ISIN\nUS0378331005\n", "Symbol")],
    ids=["empty", "no ISIN", "ISIN only"],
)
def test_unusable_isin_cache_names_the_file(tmp_path, content, reason):
    path = tmp_path / "isin.csv"
    path.write_text(content)
    with pytest.raises(DepotRiskError, match=rf"isin\.csv.*{reason}") as error:
        load_isin_cache(path)
    assert "Delete" in str(error.value)


@pytest.mark.parametrize("path", ["folder", "folder/depot.csv/out.csv"], ids=["a folder", "below a file"])
def test_unusable_output_path_is_reported_in_one_line(tmp_path, capsys, path):
    (tmp_path / "folder").mkdir()
    depot = _depot(tmp_path / "folder", HEADER + "ABC123;A.DE;A;aktie;1\n")
    infos = pd.DataFrame({"Price": [10.0], "Sektor": ["Technology"], "Standort": ["Germany"]})
    paths = {"--depot": depot, "--isin-cache": tmp_path / "isin.csv", "--output": tmp_path / path}
    with (
        patch("depot_risk_assessment.depot.get_infos_for", return_value=infos),
        pytest.raises(SystemExit) as exit_info,
    ):
        cli_main(["process", *[str(part) for pair in paths.items() for part in pair]])
    assert exit_info.value.code == 1
    err = capsys.readouterr().err
    assert "Traceback" not in err
    assert "ERROR" in err.splitlines()[-1] and str(tmp_path / "folder") in err.splitlines()[-1]


def test_a_folder_as_depot_is_reported_in_one_line(tmp_path, capsys):
    with pytest.raises(SystemExit) as exit_info:
        cli_main(["check", "--depot", str(tmp_path)])
    assert exit_info.value.code == 1
    (line,) = capsys.readouterr().err.splitlines()
    assert line.endswith(f"Is a directory: {tmp_path}")


@pytest.mark.parametrize("wkn", ["A142N1 ", " a142n1", "A142N1"])
def test_wkn_and_ticker_are_read_without_spaces_and_the_wkn_in_upper_case(tmp_path, wkn):
    held = _held(tmp_path, HEADER + f"{wkn}; QDVE.DE ;x;etf;5\n")
    assert held[["wkn", "ticker"]].values.tolist() == [["A142N1", "QDVE.DE"]]


@pytest.mark.parametrize("ticker", ["", "  "])
def test_held_row_without_ticker_names_the_wkn(tmp_path, ticker):
    """Or the info, if the row has no WKN either."""
    rows = f"SOLD;{ticker};S;aktie;\n716460;{ticker};SAP;aktie;5\n;{ticker};Some Fund;etf;1\n"
    with pytest.raises(PipelineValidationError, match=r"Empty 'ticker'.*\['716460', 'Some Fund'\]"):
        _held(tmp_path, HEADER + rows)


def test_the_logged_value_is_said_to_be_of_today(tmp_path, caplog):
    held = _held(tmp_path, HEADER + "ABC123;A.DE;A;aktie;2\n")
    infos = pd.DataFrame({"Price": [10.0], "Sektor": [None], "Standort": [None]})
    with (
        caplog.at_level(logging.INFO),
        patch("depot_risk_assessment.depot.get_infos_for", return_value=infos),
    ):
        enrich_with_market_data(held, "01.01.2026")
    assert "quantities of 01.01.2026 at today's prices: €20.00" in caplog.text


@pytest.mark.parametrize("newline", ["\n", "\r\n", "\r"])
def test_line_endings(tmp_path, newline):
    content = (HEADER + "ABC123;A.DE;A;aktie;1\nDEF456;B.DE;B;aktie;2\n").replace("\n", newline)
    assert _held(tmp_path, content)["wkn"].tolist() == ["ABC123", "DEF456"]


@pytest.mark.parametrize("column", ["Sektor", "Standort"])
def test_completely_empty_label_column_is_filled_from_yahoo(tmp_path, column):
    depot = read_depot(_depot(tmp_path, f"wkn;ticker;info;type;01.01.2026;{column}\nABC123;A.DE;A;aktie;2;\n"))
    infos = pd.DataFrame({"Price": [10.0], "Sektor": ["Technology"], "Standort": ["Germany"]})
    with patch("depot_risk_assessment.depot.get_infos_for", return_value=infos):
        enriched = enrich_with_market_data(held_positions(depot, "01.01.2026"), "01.01.2026")
    assert enriched[column].tolist() == infos[column].tolist()
