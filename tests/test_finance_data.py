"""Tests for finance_data (price conversion, symbol search), with Yahoo mocked out."""

import warnings
from unittest.mock import patch

import pytest
from yfinance.exceptions import YFRateLimitError

from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.finance_data import RateLimitError, get_info_for, search_symbol


@pytest.mark.parametrize(
    ("quoted", "major"),
    [("GBp", "GBP"), ("GBX", "GBP"), ("ILA", "ILS"), ("ZAc", "ZAR")],
)
def test_minor_currency_units_are_divided_by_100(quoted, major):
    with (
        patch(
            "depot_risk_assessment.finance_data.get_ticker_info",
            return_value={"regularMarketPrice": 250.0, "currency": quoted},
        ),
        patch("depot_risk_assessment.finance_data._get_eur_rate", side_effect={major: 2.0}.__getitem__),
    ):
        assert get_info_for("X")["Price"] == pytest.approx(5.0)


def _search_answer(quotes: list[dict] | None):
    """Patch yf.Search; None stands for an answer without a result list (error page, broken JSON)."""
    search = patch("depot_risk_assessment.finance_data.yf.Search")
    mock = search.start()
    mock.return_value.response = {} if quotes is None else {"quotes": quotes}
    mock.return_value.quotes = quotes or []
    return search, mock


@pytest.mark.parametrize(("quotes", "expected"), [([{"symbol": "NVDA"}], "NVDA"), ([], None)])
def test_search_symbol_returns_first_symbol_or_none(quotes, expected):
    search, mock = _search_answer(quotes)
    try:
        assert search_symbol("US67066G1040") == expected
        mock.assert_called_once_with("US67066G1040", max_results=1, news_count=0)
    finally:
        search.stop()


def test_search_symbol_does_not_take_a_broken_answer_for_no_result():
    search, _ = _search_answer(None)
    try:
        with pytest.raises(DepotRiskError, match="US67066G1040"):
            search_symbol("US67066G1040")
    finally:
        search.stop()


@pytest.mark.parametrize(
    ("patched", "call"),
    [
        ("yf.Search", lambda: search_symbol("US67066G1040")),
        ("yf.Ticker", lambda: get_info_for("SAP.DE")),
    ],
)
def test_rate_limit_is_reported_as_such(patched, call):
    with (
        patch(f"depot_risk_assessment.finance_data.{patched}", side_effect=YFRateLimitError()),
        pytest.raises(RateLimitError, match=r"rate limiting.*[Rr]etry later"),
    ):
        call()


def test_rate_limit_on_the_exchange_rate_is_reported_as_such():
    with (
        patch(
            "depot_risk_assessment.finance_data.get_ticker_info",
            return_value={"regularMarketPrice": 1.0, "currency": "CHF"},
        ),
        patch("depot_risk_assessment.finance_data.yf.Ticker", side_effect=YFRateLimitError()),
        pytest.raises(RateLimitError),
    ):
        get_info_for("NESN.SW")


@pytest.mark.parametrize("module", ["depot_risk_assessment.depot", "__main__"])
def test_warnings_from_the_package_are_errors(module):
    with pytest.raises(FutureWarning):
        warnings.warn_explicit("boom", FutureWarning, "file.py", 1, module=module)


@pytest.mark.live
def test_yahoo_resolves_an_isin():
    assert search_symbol("US67066G1040") == "NVDA"
