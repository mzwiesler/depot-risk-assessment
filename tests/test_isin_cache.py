"""Tests for the Yahoo lookup of ISINs and the cache it fills, with Yahoo mocked out."""

import logging
import pathlib
from unittest.mock import patch

import pandas as pd
import pytest

from depot_risk_assessment.finance_data import RateLimitError
from depot_risk_assessment.isin_cache import get_infos_from_yahoo, normalize_isin
from depot_risk_assessment.main import ISIN_CACHE_COLUMNS, load_isin_cache, save_isin_cache
from depot_risk_assessment.merge import merge_all_etfs
from depot_risk_assessment.schemas import HOLDING_COLUMNS

APPLE = "US0378331005"
MICROSOFT = "US5949181045"
NVIDIA = "US67066G1040"


def _holdings(*rows: tuple[str | None, str]) -> pd.DataFrame:
    return pd.DataFrame(list(rows), columns=["ISIN", "Name"])


def _empty_cache() -> pd.DataFrame:
    return pd.DataFrame(columns=ISIN_CACHE_COLUMNS, dtype=object)


def _lookup(holdings: pd.DataFrame, search, cache: pd.DataFrame | None = None, info=None):
    """Run get_infos_from_yahoo; returns its result and the queries that were searched."""
    cache = _empty_cache() if cache is None else cache
    with (
        patch("depot_risk_assessment.isin_cache.search_symbol", side_effect=search) as search_mock,
        patch(
            "depot_risk_assessment.isin_cache.get_ticker_info",
            side_effect=info or (lambda symbol: {"sector": "Technology", "country": "United States"}),
        ),
    ):
        result = get_infos_from_yahoo(holdings, cache)
    return result, [c.args[0] for c in search_mock.call_args_list]


@pytest.mark.parametrize("isin", [None, float("nan"), "", "-", "CASH_EUR", APPLE + "0"])
def test_only_real_isins_are_looked_up(isin):
    result, queries = _lookup(_holdings((isin, "EUR Cash")), lambda query: "X")
    assert queries == []
    assert result.empty


def test_name_is_searched_when_the_isin_has_no_result():
    result, queries = _lookup(_holdings((APPLE, "Apple Inc")), {APPLE: None, "Apple Inc": "AAPL"}.get)
    assert queries == [APPLE, "Apple Inc"]
    assert result["Symbol"].tolist() == ["AAPL"]


def test_no_result_is_stored_with_an_empty_symbol():
    result, _ = _lookup(_holdings((APPLE, "Apple Inc")), lambda query: None)
    assert result["ISIN"].tolist() == [APPLE]
    assert result["Symbol"].isna().all()
    _, queries = _lookup(_holdings((APPLE, "Apple Inc")), lambda query: None, cache=result)
    assert queries == []


def test_cached_and_repeated_isins_are_searched_once():
    cache = pd.DataFrame({"ISIN": [APPLE]})
    _, queries = _lookup(_holdings((APPLE, "A"), (MICROSOFT, "M"), (MICROSOFT, "M")), lambda query: "MSFT", cache=cache)
    assert queries == [MICROSOFT]


def test_failure_for_one_holding_does_not_stop_the_others(caplog):
    def info(symbol):
        if symbol == APPLE:
            raise ConnectionError("network down")
        return {}

    result, _ = _lookup(_holdings((APPLE, "A"), (MICROSOFT, "M")), lambda query: query, info=info)
    # the failed one is not stored, so the next run tries again
    assert result["ISIN"].tolist() == [MICROSOFT]
    assert APPLE in caplog.text


def test_rate_limit_stops_and_keeps_what_was_found(caplog):
    def search(query):
        if query == MICROSOFT:
            raise RateLimitError("Yahoo Finance is rate limiting requests.")
        return "SYM"

    with caplog.at_level(logging.WARNING):
        result, queries = _lookup(_holdings((APPLE, "A"), (MICROSOFT, "M"), (NVIDIA, "N")), search)
    assert queries == [APPLE, MICROSOFT]
    assert result["ISIN"].tolist() == [APPLE]
    assert "rate limiting" in caplog.text


def test_the_number_of_lookups_is_logged_before_the_first_one(caplog):
    logged = []
    with caplog.at_level(logging.INFO):
        _lookup(
            _holdings((APPLE, "A"), (MICROSOFT, "M"), (NVIDIA, "N"), (None, "Cash")),
            lambda query: logged.append(caplog.text) or "SYM",
            cache=pd.DataFrame({"ISIN": [APPLE]}),
        )
        assert "2 ISINs" in logged[0] and "minutes" in logged[0]
        caplog.clear()
        _lookup(_holdings((APPLE, "A")), lambda query: "SYM", cache=pd.DataFrame({"ISIN": [APPLE]}))
    assert caplog.text == ""


def test_loading_the_cache_drops_rows_without_a_real_isin(tmp_path):
    path = tmp_path / "cache.csv"
    path.write_text(f"ISIN,Symbol,Sektor,Standort,Name\nCASH,CASH,,,Pathward Financial\n{APPLE.lower()},AAPL,,,Apple\n")
    assert load_isin_cache(path)["ISIN"].tolist() == [APPLE]


def test_loading_the_cache_drops_duplicate_and_missing_isins(tmp_path):
    path = tmp_path / "cache.csv"
    path.write_text(f"ISIN,Symbol,Sektor,Standort,Name\n{APPLE},AAPL,,,Apple\n{APPLE},APC.DE,,,Apple\n,CSH,,,Cash\n")
    cache = load_isin_cache(path)
    assert cache["ISIN"].tolist() == [APPLE]
    assert cache["Symbol"].tolist() == ["AAPL"]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(f" {APPLE.lower()}\n", APPLE), ("Cash", "Cash"), (" us03783310 ", " us03783310 "), (None, None)],
)
def test_only_real_isins_are_normalized(raw, expected):
    assert normalize_isin(raw) == expected


def _etfs() -> list[pd.DataFrame]:
    by_isin = [(APPLE, None, "Apple Inc", None, None, 600.0), (MICROSOFT, None, "Microsoft Corp", None, None, 400.0)]
    by_ticker = [(None, "NVDA", "Nvidia Corp", "IT", "USA", 600.0), (None, "TSM", "TSMC", "IT", "Taiwan", 400.0)]
    return [pd.DataFrame(rows, columns=HOLDING_COLUMNS) for rows in [by_isin, by_ticker]]


@pytest.mark.parametrize("symbols", [{}, {APPLE: "AAPL"}], ids=["no symbol at all", "one symbol"])
def test_holdings_without_symbol_fall_back_to_their_name(tmp_path: pathlib.Path, symbols):
    """Through merge_all_etfs, first with fresh lookups and then with the cache read back from disk."""
    path = tmp_path / "cache.csv"
    expected = {symbols.get(APPLE, "Apple Inc"), "Microsoft Corp", "NVDA", "TSM"}
    with (
        patch("depot_risk_assessment.isin_cache.search_symbol", side_effect=symbols.get) as search,
        patch("depot_risk_assessment.isin_cache.get_ticker_info", return_value={}),
    ):
        merged, cache, _ = merge_all_etfs(_etfs(), load_isin_cache(path))
        save_isin_cache(cache, path)
        search.reset_mock()
        again, *_ = merge_all_etfs(_etfs(), load_isin_cache(path))
        search.assert_not_called()

    for result in [merged, again]:
        assert set(result["Emittententicker"]) == expected
        assert result["Wert"].sum() == pytest.approx(2000.0)
