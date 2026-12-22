"""Tests that every provider's file becomes the same holdings schema."""

import datetime
import logging
import pathlib
import zipfile
from collections.abc import Callable

import pandas as pd
import pytest

from depot_risk_assessment.companies import normalize_ticker
from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.etf_handling import read_compositions, scale_compositions
from depot_risk_assessment.providers import amundi, get_provider, to_holdings
from depot_risk_assessment.schemas import HOLDING_COLUMNS
from depot_risk_assessment.ticker_config import EtfSource
from tests.compositions import (
    HANETF_COLUMNS,
    ISHARES_COLUMNS,
    write_amundi,
    write_hanetf,
    write_invesco,
    write_ishares,
    write_ishares_with_weights,
    write_xlsx,
    write_xtrackers,
)

APPLE = "US0378331005"
MICROSOFT = "US5949181045"
USA = "Vereinigte Staaten"
CASH = "Barmittel & Derivate"
XTRACKERS_USA = "Vereinigte Staaten von Amerika"

WRITERS: dict[str, Callable] = {
    "iShares": write_ishares,
    "amundi": write_amundi,
    "xtrackers": write_xtrackers,
    "hanetf": write_hanetf,
    "invesco": write_invesco,
}

# Every file lists Apple (60 %), Microsoft (30 %), cash (10 %), a holding with weight 0 and one without a weight.
ROWS = {
    "iShares": [
        ("AAPL", "APPLE", "IT", "Aktien", "600", USA),
        ("MSFT", "MICROSOFT", "IT", "Aktien", "300", USA),
        ("USD", "USD CASH", CASH, "Geldmarkt", "100", USA),
        ("ZERO", "ZERO", "Energie", "Aktien", "0", "Jersey"),
        ("NONE", "UNWEIGHTED", "Energie", "Aktien", "-", "Jersey"),
    ],
    "amundi": [
        ("EQUITY_ORDINARY", "AAPL UW", APPLE, "APPLE INC", 0.6, "USD", "Information Technology", "United States"),
        ("EQUITY_ORDINARY", "MSFT UW", MICROSOFT, "MICROSOFT", 0.3, "USD", "Information Technology", "United States"),
        ("CASH", None, None, None, 0.1, "EUR", None, None),
        ("EQUITY_ORDINARY", "ZERO UW", "US0000000002", "ZERO", 0.0, "USD", "Energy", "Jersey"),
        ("EQUITY_ORDINARY", "NONE UW", "US0000000003", "UNWEIGHTED", None, "USD", "Energy", "Jersey"),
    ],
    "xtrackers": [
        ("APPLE INC", APPLE, XTRACKERS_USA, "Aktien", "Informationstechnologie", 0.6),
        ("MICROSOFT", MICROSOFT, XTRACKERS_USA, "Aktien", "Informationstechnologie", 0.3),
        ("US DOLLAR", "_CURRENCYUSD", XTRACKERS_USA, "Cash", "unbekannt", 0.1),
        ("ZERO", "US0000000002", "Jersey", "Aktien", "Finanzen", 0),
        ("UNWEIGHTED", "US0000000003", "Jersey", "Aktien", "Finanzen", "N/A"),
    ],
    "hanetf": [
        ("APPLE INC USD0.00001", "United States", APPLE, 0.6),
        ("MICROSOFT", "United States", MICROSOFT, 0.3),
        ("CASH", "Cash", "NONE", 0.1),
        ("ZERO", "United States", "US0000000002", 0),
        ("UNWEIGHTED", "United States", "US0000000003", None),
    ],
    "invesco": [
        ("Apple Inc USD0.00001", APPLE, 60),
        ("Microsoft Corp USD0.00000625", MICROSOFT, 30),
        ("Cash", None, 10),
        ("Zero Corp", "US0000000002", 0),
        ("Unweighted Corp", "US0000000003", None),
    ],
}

EXPECTED = {
    "iShares": [
        (None, "AAPL", "APPLE", "IT", USA, 600.0),
        (None, "MSFT", "MICROSOFT", "IT", USA, 300.0),
        (None, None, "USD CASH", CASH, None, 100.0),
    ],
    "amundi": [
        (APPLE, "AAPL", "APPLE INC", "IT", USA, 600.0),
        (MICROSOFT, "MSFT", "MICROSOFT", "IT", USA, 300.0),
        (None, None, "EUR CASH", CASH, None, 100.0),
    ],
    "xtrackers": [
        (APPLE, None, "APPLE INC", "IT", USA, 600.0),
        (MICROSOFT, None, "MICROSOFT", "IT", USA, 300.0),
        (None, None, "US DOLLAR", CASH, None, 100.0),
    ],
    "hanetf": [
        (APPLE, None, "APPLE INC", None, USA, 600.0),
        (MICROSOFT, None, "MICROSOFT", None, USA, 300.0),
        (None, None, "CASH", CASH, None, 100.0),
    ],
    "invesco": [
        (APPLE, None, "Apple Inc", None, None, 600.0),
        (MICROSOFT, None, "Microsoft Corp", None, None, 300.0),
        (None, None, "Cash", CASH, None, 100.0),
    ],
}


def _rows(holdings: pd.DataFrame) -> list[tuple]:
    """The rows as tuples, with None for missing labels and the value rounded against float noise."""
    labels = holdings[HOLDING_COLUMNS[:-1]].astype(object).where(holdings[HOLDING_COLUMNS[:-1]].notna(), None)
    return [(*row, round(wert, 9)) for row, wert in zip(labels.values.tolist(), holdings["Wert"], strict=True)]


def _holdings(path: pathlib.Path, provider: str, *rows: tuple, value: float = 1000.0) -> pd.DataFrame:
    WRITERS[provider](path, *rows)
    return to_holdings(get_provider(provider).read(path), value)


@pytest.mark.parametrize("provider", ROWS)
def test_every_format_becomes_the_same_holdings(tmp_path, caplog, provider):
    holdings = _holdings(tmp_path / "file", provider, *ROWS[provider])
    assert list(holdings.columns) == HOLDING_COLUMNS
    assert _rows(holdings) == EXPECTED[provider]
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []  # no unknown label


class TestIshares:
    def test_tickers_are_text(self, tmp_path):
        """NA is National Bank of Canada, 0700 is Tencent."""
        tickers = ["NA", "0700", "TRUE", "1E5", "NAN"]
        rows = [(ticker, f"N{i}", "IT", "Aktien", "1", USA) for i, ticker in enumerate(tickers)]
        assert _holdings(tmp_path / "file", "iShares", *rows)["Emittententicker"].tolist() == tickers

    @pytest.mark.parametrize(
        "asset_class", ["FX", "Futures", "Geldmarkt", "Money Market", "Cash Collateral and Margins"]
    )
    def test_a_row_that_is_no_security_has_neither_ticker_nor_country(self, tmp_path, asset_class):
        """COP is the Colombian peso, and also ConocoPhillips."""
        holdings = _holdings(tmp_path / "file", "iShares", ("COP", "COP/USD", "-", asset_class, "5", USA))
        assert _rows(holdings) == [(None, None, "COP/USD", CASH, None, 1000.0)]

    def test_an_unknown_asset_class_counts_as_a_security(self, tmp_path):
        holdings = _holdings(tmp_path / "file", "iShares", ("ABC", "ABC", "IT", "Genussscheine", "5", USA))
        assert _rows(holdings) == [(None, "ABC", "ABC", "IT", USA, 1000.0)]


class TestAmundi:
    @pytest.mark.parametrize(
        ("bbg", "other"),
        [("ASML NA", "ASML"), ("NOVOB DC", "NOVO B"), ("NOVOB DC", "NOVO-B"), ("BT/A LN", "BT.A"), ("UU/ LN", "UU.")],
    )
    def test_the_ticker_matches_the_one_of_other_providers(self, tmp_path, bbg, other):
        row = ("EQUITY_ORDINARY", bbg, APPLE, "A", 1.0, "EUR", "Energy", "France")
        (ticker,) = _holdings(tmp_path / "file", "amundi", row)["Emittententicker"]
        assert normalize_ticker(ticker) == normalize_ticker(other)

    def test_a_future_has_neither_identifier_nor_country(self, tmp_path):
        """Its ISIN is real, but Yahoo must not be asked for it."""
        row = ("FUTURE", "FUEH7", "DE000F3WVV02", "STOXX EURO ESG-X 03/27", 1.0, "EUR", "", "Supranationals")
        holdings = _holdings(tmp_path / "file", "amundi", row)
        assert _rows(holdings) == [(None, None, "STOXX EURO ESG-X 03/27", CASH, None, 1000.0)]

    @pytest.mark.parametrize(("age", "warnings"), [(0, 0), (30, 0), (31, 1), (76, 1)])
    def test_an_old_composition_is_used_but_warned_about_once(self, tmp_path, caplog, monkeypatch, age, warnings):
        """Real case: the composition of the TecDAX fund was of 07.10.2026 on 22.12.2026."""
        date = datetime.date(2026, 10, 7)
        monkeypatch.setattr(amundi, "_today", lambda: date + datetime.timedelta(days=age))
        write_amundi(tmp_path / "ETF908.json", *ROWS["amundi"], date=date)
        assert get_provider("amundi").read(tmp_path / "ETF908.json")["Gewichtung"].sum() == pytest.approx(1)
        messages = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert len(messages) == warnings
        assert all("ETF908.json" in message and "07.10.2026" in message for message in messages)

    @pytest.mark.parametrize("date", ['""', "null", '"unknown"'])
    def test_an_unreadable_date_does_not_matter(self, tmp_path, caplog, date):
        write_amundi(tmp_path / "file", *ROWS["amundi"], date=datetime.date(2026, 10, 7))
        path = tmp_path / "file"
        path.write_text(path.read_text().replace('"2026-10-07"', date))
        assert len(get_provider("amundi").read(path)) == 5
        assert caplog.text == ""

    def test_an_unknown_number_of_holdings_does_not_matter(self, tmp_path):
        write_amundi(tmp_path / "file", *ROWS["amundi"], total=99)
        path = tmp_path / "file"
        path.write_text(path.read_text().replace('"totalNumberOfInstruments": 99', '"totalNumberOfInstruments": null'))
        assert len(get_provider("amundi").read(path)) == 5

    def test_an_incomplete_composition_fails(self, tmp_path):
        write_amundi(tmp_path / "file", *ROWS["amundi"], total=80)
        with pytest.raises(DepotRiskError, match="5 of 80 holdings"):
            get_provider("amundi").read(tmp_path / "file")

    @pytest.mark.parametrize("answer", ['{"products":[]}', '{"products":[{"composition":null}]}', "[]"])
    def test_an_answer_without_a_composition_fails(self, tmp_path, answer):
        """This is what an unknown ISIN gives."""
        (tmp_path / "file").write_text(answer)
        with pytest.raises(DepotRiskError, match=r"amundi.*ISIN"):
            get_provider("amundi").read(tmp_path / "file")


class TestInvesco:
    def test_rows_without_an_isin_are_cash_and_are_named(self, tmp_path, caplog):
        """Otherwise a share whose ISIN is missing would become cash without a notice."""
        rows = [
            ("Apple Inc", APPLE, 97),
            ("USD CASH", None, 1),
            ("NASDAQ 100 E-MINI MAR27", "-", 2),
            ("Zero Corp", None, 0),
            ("Unweighted Corp", None, None),
        ]
        with caplog.at_level(logging.INFO):
            holdings = _holdings(tmp_path / "801498.xlsx", "invesco", *rows)
        assert _rows(holdings) == [
            (APPLE, None, "Apple Inc", None, None, 970.0),
            (None, None, "USD CASH", CASH, None, 10.0),
            (None, None, "NASDAQ 100 E-MINI MAR27", CASH, None, 20.0),
        ]
        (message,) = [r.getMessage() for r in caplog.records]
        assert "801498.xlsx" in message and "['USD CASH', 'NASDAQ 100 E-MINI MAR27']" in message

    @pytest.mark.parametrize("scale", [1, 100])
    def test_weights_may_be_fractions_or_percent(self, tmp_path, scale):
        rows = [("Apple Inc", APPLE, 0.6 * scale), ("Microsoft Corp", MICROSOFT, 0.4 * scale)]
        assert _holdings(tmp_path / "file", "invesco", *rows)["Wert"].tolist() == pytest.approx([600, 400])

    @pytest.mark.parametrize("scale", [1, 100])
    def test_an_export_of_the_ten_largest_holdings_only_fails(self, tmp_path, scale):
        write_invesco(tmp_path / "file", *[(f"N{i}", APPLE, 0.048 * scale) for i in range(10)])
        with pytest.raises(DepotRiskError, match=r"add up to 48\.0 %, so holdings are missing"):
            get_provider("invesco").read(tmp_path / "file")


# The position of the weight in a row of ROWS, and a row with the total of a table
WEIGHTS = {"amundi": 4, "xtrackers": 5, "hanetf": 3, "invesco": 2}
TOTAL = {
    "amundi": ("", None, None, "TOTAL", 1.0, None, None, None),
    "xtrackers": ("TOTAL", None, None, None, None, 1.0),
    "hanetf": ("TOTAL", None, None, 1.0),
    "invesco": ("TOTAL", None, 100),
}


class TestIncompleteFiles:
    """to_holdings() would scale up what is left, so that the other holdings get too large."""

    @pytest.mark.parametrize("provider", WEIGHTS)
    def test_missing_holdings_fail(self, tmp_path, provider):
        WRITERS[provider](tmp_path / "file", *ROWS[provider][:2])
        with pytest.raises(DepotRiskError, match=rf"{provider}.*add up to 90\.0 %, so holdings are missing"):
            get_provider(provider).read(tmp_path / "file")

    @pytest.mark.parametrize("provider", WEIGHTS)
    def test_missing_weights_fail(self, tmp_path, provider):
        i, rows = WEIGHTS[provider], ROWS[provider]
        WRITERS[provider](tmp_path / "file", (*rows[0][:i], None, *rows[0][i + 1 :]), *rows[1:])
        with pytest.raises(DepotRiskError, match=r"add up to 40\.0 %, so holdings are missing"):
            get_provider(provider).read(tmp_path / "file")

    @pytest.mark.parametrize("provider", WEIGHTS)
    def test_a_row_with_the_total_fails(self, tmp_path, provider):
        WRITERS[provider](tmp_path / "file", *ROWS[provider], TOTAL[provider])
        with pytest.raises(DepotRiskError, match=r"add up to 200\.0 %, so rows are counted twice"):
            get_provider(provider).read(tmp_path / "file")

    @pytest.mark.parametrize(("total", "valid"), [(0.949, False), (0.951, True), (1.049, True), (1.051, False)])
    def test_real_funds_do_not_add_up_to_exactly_100_percent(self, tmp_path, total, valid):
        write_hanetf(tmp_path / "file", ("A", "India", APPLE, total))
        if valid:
            assert len(get_provider("hanetf").read(tmp_path / "file")) == 1
        else:
            with pytest.raises(DepotRiskError, match="add up to"):
                get_provider("hanetf").read(tmp_path / "file")

    @pytest.mark.parametrize(
        ("values", "weights"),
        [
            ((600, 0, 100), (60, 30, 10)),  # cut off or missing holding
            ((600, "-", 100), (60, 30, 10)),
            ((950, "-", 10), (95, 4, 1)),  # the others change by less than a rounding error
            ((600, 300, 100, 1000), (60, 30, 10, 100)),  # total row
            ((600, 0.3, 100), (60, 30, 10)),  # 300 with another separator
        ],
    )
    def test_ishares_market_values_that_do_not_match_the_weights_fail(self, tmp_path, values, weights):
        rows = [
            (f"T{i}", f"N{i}", "IT", "Aktien", v, USA, w) for i, (v, w) in enumerate(zip(values, weights, strict=True))
        ]
        write_ishares_with_weights(tmp_path / "file", *rows)
        with pytest.raises(
            DepotRiskError, match=r"iShares: N\d has [\d.]+ % of the market value, but a weight of \d+ %"
        ):
            get_provider("iShares").read(tmp_path / "file")

    def test_ishares_weights_are_rounded(self, tmp_path):
        rows = [("A", "A", "IT", "Aktien", 6550, USA, 65), ("B", "B", "IT", "Aktien", 3450, USA, 35)]
        write_ishares_with_weights(tmp_path / "file", *rows)
        assert get_provider("iShares").read(tmp_path / "file")["Gewichtung"].tolist() == [6550, 3450]


@pytest.mark.parametrize("provider", ["invesco", "hanetf"])
def test_par_value_is_cut_off_but_a_currency_name_is_kept(tmp_path, provider):
    names = ["ACME INC USD0.001", "USD CASH", "FUSDA CORP"]
    rows = [{"invesco": (n, APPLE, 1 / 3), "hanetf": (n, "India", APPLE, 1 / 3)}[provider] for n in names]
    assert _holdings(tmp_path / "file", provider, *rows)["Name"].tolist() == ["ACME INC", "USD CASH", "FUSDA CORP"]


class TestInvalidFiles:
    @pytest.mark.parametrize("provider", ROWS)
    @pytest.mark.parametrize("content", [b"", b"<!DOCTYPE html>\n<html>,,,\n</html>\n", b"\xff" * 200_000])
    def test_another_kind_of_file_names_provider_and_file(self, tmp_path, provider, content):
        path = tmp_path / "ABC123.x"
        path.write_bytes(content)
        with pytest.raises(DepotRiskError) as error:
            get_provider(provider).read(path)
        assert provider in str(error.value) and "ABC123.x" in str(error.value)
        assert "\n" not in str(error.value)

    def test_a_long_page_without_line_breaks(self, tmp_path):
        """More than the csv module accepts in one field."""
        (tmp_path / "page").write_text("<html>" + "x" * 200_000)
        with pytest.raises(DepotRiskError, match="page"):
            get_provider("iShares").read(tmp_path / "page")

    def test_a_zip_archive_that_is_no_workbook(self, tmp_path):
        with zipfile.ZipFile(tmp_path / "file", "w") as archive:
            archive.writestr("readme.txt", "x")
        with pytest.raises(DepotRiskError, match=r"hanetf.*XLSX"):
            get_provider("hanetf").read(tmp_path / "file")

    def test_a_workbook_with_a_cut_off_sheet(self, tmp_path):
        write_xtrackers(tmp_path / "original", *ROWS["xtrackers"])
        with zipfile.ZipFile(tmp_path / "original") as original, zipfile.ZipFile(tmp_path / "file", "w") as cut:
            for item in original.infolist():
                content = original.read(item)
                cut.writestr(item, content[: len(content) // 2] if "worksheets/" in item.filename else content)
        with pytest.raises(DepotRiskError, match=r"xtrackers.*XLSX"):
            get_provider("xtrackers").read(tmp_path / "file")

    def test_missing_columns_are_named_in_a_csv_file(self, tmp_path):
        path = tmp_path / "ABC123.csv"
        header = ISHARES_COLUMNS.replace("Market Value", "Marktwert").replace("Location", "Standort")
        path.write_text(f',"2026-12-18"\n\n{header}\n')
        with pytest.raises(DepotRiskError) as error:
            get_provider("iShares").read(path)
        assert str(error.value).endswith("missing columns ['Market Value', 'Location']")
        assert "ABC123.csv" in str(error.value) and "iShares" in str(error.value)

    def test_missing_columns_are_named_in_a_workbook(self, tmp_path):
        write_xlsx(
            tmp_path / "file", [["Security Description", "ISIN", "Exposure Country", "Anteil"], ["A", "B", "C", 1]]
        )
        with pytest.raises(DepotRiskError, match=r"missing columns \['Weight'\]"):
            get_provider("hanetf").read(tmp_path / "file")

    def test_missing_columns_are_named_in_a_json_file(self, tmp_path):
        write_amundi(tmp_path / "file", *ROWS["amundi"])
        path = tmp_path / "file"
        path.write_text(path.read_text().replace('"bbg"', '"ticker"'))
        with pytest.raises(DepotRiskError, match=r"missing columns \['bbg'\]"):
            get_provider("amundi").read(path)

    @pytest.mark.parametrize("weight", ["12,5", "1.234.567", "viel"])
    def test_a_weight_that_is_no_number_fails(self, tmp_path, weight):
        write_ishares(tmp_path / "file", ("A", "A", "IT", "Aktien", weight, USA))
        with pytest.raises(DepotRiskError, match=weight):
            get_provider("iShares").read(tmp_path / "file")

    @pytest.mark.parametrize("provider", ROWS)
    def test_a_file_without_any_weight_fails(self, tmp_path, provider):
        WRITERS[provider](tmp_path / "file", *ROWS[provider][3:])
        with pytest.raises(DepotRiskError, match="no holding with a weight"):
            get_provider(provider).read(tmp_path / "file")


def test_the_header_is_found_wherever_it_is(tmp_path):
    table = [[*HANETF_COLUMNS, "New column"], ["ACME", 1, 1.0, "INR", "X", "India", "Asia", APPLE, 1.0, "new"]]
    for name, above in [("first", []), ("later", [["Weight", "of the fund"], *[["text"]] * 9])]:
        write_xlsx(tmp_path / name, [*above, *table])
        assert get_provider("hanetf").read(tmp_path / name)["Name"].tolist() == ["ACME"]


def test_a_workbook_with_broken_styles_can_be_read_and_nothing_is_written(tmp_path):
    WRITERS["xtrackers"](tmp_path / "original", *ROWS["xtrackers"])
    with zipfile.ZipFile(tmp_path / "original") as original, zipfile.ZipFile(tmp_path / "file", "w") as broken:
        for item in original.infolist():
            broken.writestr(item, b"<broken" if item.filename == "xl/styles.xml" else original.read(item))
    before = sorted(tmp_path.iterdir())
    assert _rows(to_holdings(get_provider("xtrackers").read(tmp_path / "file"), 1000.0)) == EXPECTED["xtrackers"]
    assert sorted(tmp_path.iterdir()) == before


def test_an_unknown_provider_names_the_available_ones():
    with pytest.raises(DepotRiskError, match=r"'ishares'.*iShares, xtrackers"):
        get_provider("ishares")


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


def _load(folder: pathlib.Path, rows: list[tuple], values: list[float]) -> list[pd.DataFrame]:
    write_xtrackers(folder / "XTR001.xlsx", *rows)
    config = {"XTR001": EtfSource("xtrackers", "unused")}
    return scale_compositions(read_compositions(config, folder), pd.DataFrame({"wkn": "XTR001", "Wert": values}))


def test_an_etf_held_in_two_rows_is_loaded_once_with_the_sum(tmp_path):
    (holdings,) = _load(tmp_path, ROWS["xtrackers"], [600.0, 400.0])
    assert _rows(holdings) == EXPECTED["xtrackers"]


@pytest.mark.parametrize("rows", [[], ROWS["xtrackers"][3:]])
def test_a_composition_without_weights_fails_and_names_the_etf(tmp_path, rows):
    with pytest.raises(DepotRiskError, match="XTR001"):
        _load(tmp_path, rows, [1000.0])


@pytest.mark.parametrize("rows", [ROWS["xtrackers"][:2], None])
def test_a_missing_or_invalid_file_tells_the_two_ways_out(tmp_path, rows):
    with pytest.raises((DepotRiskError, FileNotFoundError)) as error:
        if rows:
            _load(tmp_path, rows, [1000.0])
        else:
            read_compositions({"XTR001": EtfSource("xtrackers", "x")}, tmp_path)
    message = str(error.value)
    assert "XTR001.xlsx" in message
    assert message.endswith(
        ". Run `depot-risk download`, or remove XTR001 from ticker_config.py to keep it as a single position."
    )
