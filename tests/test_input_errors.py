"""Tests that unusable input (depot file, settings, downloaded files) is reported instead of misread."""

import logging
import pathlib
from unittest.mock import patch

import pandas as pd
import pytest

from depot_risk_assessment.cli import main as cli_main
from depot_risk_assessment.depot import enrich_with_market_data, held_positions, read_depot
from depot_risk_assessment.download_main import DownloadError, download_compositions
from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.finance_data import get_info_for
from depot_risk_assessment.main import run_pipeline, save_isin_cache
from depot_risk_assessment.validation import PipelineValidationError

HEADER = "wkn;ticker;info;type;01.01.2026\n"
ISHARES = {"ISH001": {"editor": "iShares", "url": "https://example.invalid/holdings", "file_name": "ishares_fund"}}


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
        download_compositions(ISHARES, target)
    assert "\n" not in str(error.value)


def test_html_page_does_not_replace_the_last_good_file(tmp_path, caplog):
    previous = tmp_path / "ishares_fund.csv"
    previous.write_text("old good")
    with patch("depot_risk_assessment.download_main.requests.get") as get:
        get.return_value.status_code = 200
        get.return_value.content = b"<!DOCTYPE html>\n<html>\n<head></head>\n<body>\n</body>\n</html>\n"
        with pytest.raises(DownloadError, match="ISH001"):
            download_compositions(ISHARES, tmp_path)
    assert previous.read_text() == "old good"
    assert "not a valid composition file" in caplog.text


def test_failed_download_in_run_mentions_skip_download(tmp_path, capsys):
    with (
        patch(
            "depot_risk_assessment.download_main.download_compositions",
            side_effect=DownloadError("Download failed for ['X']"),
        ),
        pytest.raises(SystemExit),
    ):
        cli_main(["run", "--depot", str(tmp_path / "none.csv"), "--no-dashboard"])
    assert "--skip-download" in capsys.readouterr().err  # the CLI replaces log handlers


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
