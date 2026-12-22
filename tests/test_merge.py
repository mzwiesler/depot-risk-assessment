"""Tests for merge_all_etfs: one row per company, whatever the funds call it, and no value lost."""

import itertools
from unittest.mock import patch

import pandas as pd
import pytest

from depot_risk_assessment.companies import normalize_ticker
from depot_risk_assessment.main import ISIN_CACHE_COLUMNS
from depot_risk_assessment.merge import merge_all_etfs
from depot_risk_assessment.schemas import HOLDING_COLUMNS, OUTPUT_COLUMNS

APPLE = "US0378331005"
MICROSOFT = "US5949181045"
NOVO = "DK0062498333"
USA = "Vereinigte Staaten"


def _etf(*rows: tuple) -> pd.DataFrame:
    """Holdings of one ETF from (ISIN, ticker, name, sector, country, value)."""
    df = pd.DataFrame(list(rows), columns=HOLDING_COLUMNS)
    return df.astype(dict.fromkeys(HOLDING_COLUMNS[:-1], "str")).astype({"Wert": float})


def _cache(*rows: tuple) -> pd.DataFrame:
    return pd.DataFrame(list(rows), columns=ISIN_CACHE_COLUMNS, dtype=object)


def _merge(*etfs: pd.DataFrame, cache: pd.DataFrame | None = None, symbols: dict | None = None):
    """Merge with Yahoo mocked; returns the merged frame, the new cache and the ISINs that were searched."""
    symbols = symbols or {}
    with (
        patch("depot_risk_assessment.isin_cache.search_symbol", side_effect=symbols.get) as search,
        patch(
            "depot_risk_assessment.isin_cache.get_ticker_info",
            return_value={"sector": "Technology", "country": "United States"},
        ),
    ):
        merged, cache, not_looked_up = merge_all_etfs(list(etfs), _cache() if cache is None else cache)
    assert list(merged.columns) == OUTPUT_COLUMNS
    assert (merged["Type"] == "ETF").all()
    assert not_looked_up.empty  # Yahoo answers every search
    assert merged[["Emittententicker", "Name"]].notna().all(axis=None)
    assert merged["Wert"].sum() == pytest.approx(sum(etf["Wert"].sum() for etf in etfs), abs=1e-9)
    return merged, cache, [c.args[0] for c in search.call_args_list]


def _records(merged: pd.DataFrame) -> list[tuple]:
    labels = merged[OUTPUT_COLUMNS[:-1]].astype(object)
    return sorted(labels.where(labels.notna(), None).itertuples(index=False, name=None), key=lambda row: -row[-1])


def test_five_etfs_that_hold_the_same_share():
    """Four or more funds of one provider used to raise a MergeError."""
    etfs = [
        _etf((APPLE, None, "APPLE INC", "IT", USA, 100.0), (None, None, f"Cash {i}", None, None, i + 1.0))
        for i in range(5)
    ]
    merged, *_ = _merge(*etfs, symbols={APPLE: "AAPL"})
    assert _records(merged)[0] == ("AAPL", "APPLE INC", "IT", USA, 500.0)
    assert len(merged) == 6


def test_same_isin_with_different_names_and_labels_is_one_row_named_by_the_largest():
    merged, *_ = _merge(
        _etf((APPLE, "AAPL", "APPLE INC", None, "Irland", 10.0)),
        _etf((APPLE, None, "Apple Inc.", "IT", USA, 30.0)),
        _etf((APPLE, None, "APPLE ORD", "Energie", None, 5.0)),
        cache=_cache((APPLE, None, None, None, "Apple")),
    )
    assert _records(merged) == [("AAPL", "Apple Inc.", "IT", USA, 45.0)]


@pytest.mark.parametrize(
    ("ticker", "other"),
    [("NOVO B", "NOVO-B"), ("BRKB", "BRK-B"), ("BRK/B", "brk.b"), ("700", "0700"), ("00700", "700"), ("BP.", "BP")],
)
def test_same_ticker_spelled_differently_in_the_same_country_is_one_row(ticker, other):
    merged, *_ = _merge(
        _etf((None, ticker, "SHORT NAME", "IT", USA, 1.0)), _etf((None, other, "Long Name Inc", "IT", USA, 2.0))
    )
    assert _records(merged) == [(other, "Long Name Inc", "IT", USA, 3.0)]


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (("MRK", "MERCK", "Deutschland"), ("MRK", "MERCK & CO INC", USA)),
        # Hong Kong and Shenzhen
        (("2601", "CHINA PACIFIC INSURANCE H", "China"), ("002601", "LB GROUP LTD A", "China")),
        # the country of one of them is not known
        (("ABC", "ALPHABETA", "Deutschland"), ("ABC", "ABC CORP", None)),
    ],
)
def test_different_companies_with_a_similar_ticker_stay_separate(first, second):
    rows = [(None, ticker, name, None, country, 1.0) for ticker, name, country in [first, second]]
    merged, *_ = _merge(_etf(rows[0]), _etf(rows[1]))
    assert sorted(merged["Name"]) == sorted([first[1], second[1]])


def test_a_ticker_that_two_companies_use_in_one_country_is_not_merged():
    """Real case: the ticker 2268 of Hong Kong was given to a new company."""
    merged, *_ = _merge(
        _etf((None, "2268", "WUXI XDC CAYMAN INC", "Gesundheitsversorgung", "China", 5.0)),
        _etf((None, "2268", "YOUYUAN INTERNATIONAL HOLDINGS LTD", "Materialien", "China", 1.0)),
    )
    assert [(r[1], r[4]) for r in _records(merged)] == [
        ("WUXI XDC CAYMAN INC", 5.0),
        ("YOUYUAN INTERNATIONAL HOLDINGS LTD", 1.0),
    ]


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (("GSK PLC", "Gesundheitsversorgung"), ("GLAXOSMITHKLINE", "Gesundheitsversorgung")),
        (("GSK PLC", "Gesundheitsversorgung"), ("GLAXOSMITHKLINE", None)),
        (("COCA-COLA HBC AG-DI", "Industrie"), ("Coca Cola HBC AG", "Nichtzyklische Konsumgüter")),
    ],
)
def test_same_ticker_is_one_company_if_sector_or_first_word_agree(first, second):
    rows = [(None, "TICK", name, sector, USA, 1.0) for name, sector in [first, second]]
    merged, *_ = _merge(_etf(rows[0]), _etf(rows[1]))
    assert merged["Wert"].tolist() == [2.0]


EQT_AB = (None, "EQT", "EQT", "Finanzwesen", "Schweden")
EQT_CORP = (None, "EQT", "EQT", "Energie", USA)


@pytest.mark.parametrize(("ab", "corp"), [(1.0, 2.0), (2.0, 1.0)])
@pytest.mark.parametrize("funds", ["one", "two", "two, other order"])
def test_two_companies_with_the_same_name_are_not_merged(funds, ab, corp):
    rows = [(*EQT_AB, ab), (*EQT_CORP, corp)]
    etfs = {"one": [_etf(*rows)], "two": [_etf(r) for r in rows], "two, other order": [_etf(r) for r in rows[::-1]]}
    merged, *_ = _merge(*etfs[funds])
    assert {row[3]: row[4] for row in _records(merged)} == {"Schweden": ab, USA: corp}


@pytest.mark.parametrize(
    "other", [("Finanzwesen", USA), ("Energie", "Schweden"), (None, USA), ("Energie", None), (None, None)]
)
def test_same_name_is_one_company_if_sector_or_country_agree_or_are_unknown(other):
    merged, *_ = _merge(_etf((*EQT_AB, 2.0)), _etf((None, "OTHER", "Eqt", *other, 1.0)))
    assert merged["Wert"].tolist() == [3.0]


@pytest.mark.parametrize("order", list(itertools.permutations(range(4))))
def test_the_order_of_the_rows_does_not_matter(order):
    """The rows without a sector must not connect the two companies."""
    rows = [
        (None, "BAC", "BANK OF AMERICA CORP", "Finanzwesen", USA, 8.0),
        (None, "BAC", "VERIZON COMMUNICATIONS", "Kommunikation", USA, 4.0),
        (None, "BAC", "Bank of America", None, USA, 2.0),
        (None, "BAC", "UNCLEAR", None, USA, 1.0),
    ]
    merged, *_ = _merge(*[_etf(rows[i]) for i in order])
    assert [(r[1], r[4]) for r in _records(merged)] == [
        ("BANK OF AMERICA CORP", 10.0),
        ("VERIZON COMMUNICATIONS", 4.0),
        ("UNCLEAR", 1.0),
    ]


@pytest.mark.parametrize("cached", [True, False])
def test_the_ticker_of_a_fund_wins_over_the_one_of_yahoo(cached):
    """Yahoo may know an ISIN by a foreign listing only: APC.DE is Apple."""
    cache = _cache((APPLE, "APC.DE", "Technology", "United States", "Apple")) if cached else None
    merged, _, searched = _merge(
        _etf((APPLE, None, "APPLE INC", "IT", USA, 9.0)),
        _etf((APPLE, "AAPL", "APPLE INC", "IT", USA, 1.0)),
        _etf((None, "AAPL", "APPLE COMPUTER", "IT", USA, 5.0)),
        cache=cache,
        symbols={APPLE: "APC.DE"},
    )
    assert _records(merged) == [("AAPL", "APPLE INC", "IT", USA, 15.0)]
    assert searched == []


def test_names_are_compared_without_extra_and_no_break_spaces():
    names = ["ACME  HOLDING AG", "Acme\xa0Holding AG", " ACME HOLDING\xa0AG "]
    merged, *_ = _merge(*[_etf((None, None, name, None, None, 1.0)) for name in names])
    assert merged["Wert"].tolist() == [3.0]


def test_same_name_is_one_row_and_keeps_the_ticker_of_the_smaller_position():
    merged, *_ = _merge(
        _etf((None, None, " Apple Inc", None, None, 9.0)), _etf((None, "AAPL", "APPLE INC ", "IT", USA, 1.0))
    )
    (row,) = _records(merged)
    assert row[0] == "AAPL"
    assert row[2:] == ("IT", USA, 10.0)


def test_holdings_without_ticker_stay_separate_and_use_their_name():
    """They used to be summed up under the name of the first one of the country."""
    merged, *_ = _merge(
        _etf(*[(None, None, name, "IT", "Indien", value) for name, value in [("A", 1.0), ("B", 2.0), ("C", 3.0)]])
    )
    assert _records(merged) == [(n, n, "IT", "Indien", v) for n, v in [("C", 3.0), ("B", 2.0), ("A", 1.0)]]


def test_cash_rows_of_several_funds_are_one_row():
    """`Cash` and `CASH` in the ISIN column used to stop the pipeline with "Duplicate keys"."""
    merged, *_ = _merge(
        _etf((None, None, "Cash", None, None, -1.0)), _etf((None, None, "CASH", "Barmittel & Derivate", None, 5.0))
    )
    assert _records(merged) == [("CASH", "CASH", "Barmittel & Derivate", None, 4.0)]


def test_yahoo_fills_only_missing_labels_of_holdings_with_isin_and_without_ticker():
    cache = _cache((NOVO, "NOVO-B.CO", "Healthcare", "Denmark", "Novo"))
    merged, new_cache, searched = _merge(
        _etf(
            (NOVO, None, "NOVO NORDISK B", None, None, 5.0),
            (APPLE, None, "APPLE INC", "Energie", "Irland", 4.0),
            (MICROSOFT, "MSFT", "MICROSOFT", None, None, 3.0),
            (None, None, "CASH", None, None, 2.0),
        ),
        cache=cache,
        symbols={APPLE: "AAPL"},
    )
    assert searched == [APPLE]
    assert _records(merged) == [
        ("NOVO-B", "NOVO NORDISK B", "Gesundheitsversorgung", "Dänemark", 5.0),
        ("AAPL", "APPLE INC", "Energie", "Irland", 4.0),
        ("MSFT", "MICROSOFT", None, None, 3.0),
        ("CASH", "CASH", None, None, 2.0),
    ]
    assert new_cache["ISIN"].tolist() == [NOVO, APPLE]
    assert new_cache["Symbol"].tolist() == ["NOVO-B.CO", "AAPL"]


def test_each_step_uses_the_labels_found_by_the_one_before():
    """The first fund has the ISIN only, the second links it to a ticker, the third knows the ticker only."""
    merged, *_ = _merge(
        _etf((APPLE, None, "APPLE COMPUTER", None, None, 5.0)),
        _etf((APPLE, "AAPL", "APPLE INC", "IT", USA, 3.0)),
        _etf((None, "AAPL", "AAPL ORD", "IT", USA, 2.0)),
        _etf((None, None, "apple computer", None, None, 1.0)),
    )
    assert _records(merged) == [("AAPL", "APPLE COMPUTER", "IT", USA, 11.0)]


def test_a_single_holding_without_any_label():
    merged, *_ = _merge(_etf((None, None, "CASH", None, None, 1.0)))
    assert _records(merged) == [("CASH", "CASH", None, None, 1.0)]


def test_no_etfs():
    cache = _cache((APPLE, "AAPL", None, None, "Apple"))
    merged, new_cache, searched = _merge(cache=cache)
    assert merged.empty and searched == []
    assert new_cache is cache


@pytest.mark.parametrize(
    ("ticker", "expected"),
    [("NOVO B", "NOVOB"), ("0700", "700"), ("000", "0"), ("000660", "000660"), ("0A1", "0A1"), ("*", "*")],
)
def test_normalize_ticker(ticker, expected):
    assert normalize_ticker(ticker) == expected
