"""HTTP failures of Yahoo, faked at the level of the session that yfinance uses."""

import json
import pathlib
from unittest.mock import patch

import pandas as pd
import pytest
from curl_cffi.requests.exceptions import ConnectionError
from curl_cffi.requests.models import Response
from yfinance.data import YfData

from depot_risk_assessment.depot import enrich_with_market_data
from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.finance_data import RateLimitError, get_info_for
from depot_risk_assessment.isin_cache import get_infos_from_yahoo
from depot_risk_assessment.validation import PipelineValidationError

APPLE = "US0378331005"
MICROSOFT = "US5949181045"


def _response(url: str, status: int, body: object) -> Response:
    response = Response()
    response.url = url
    response.status_code = status
    response.ok = status < 400
    response.content = (body if isinstance(body, str) else json.dumps(body)).encode()
    return response


class FakeSession:
    """Yahoo with a working search; quote requests answer with `status`, or `failing` symbols only."""

    def __init__(self, status: int = 200, crumb_status: int = 200, failing: str = "") -> None:
        self.status, self.crumb_status, self.failing = status, crumb_status, failing
        self.cookies: dict = {}
        self.proxies: dict = {}

    def get(self, url: str, params: dict | None = None, **kwargs: object) -> Response:
        params = params or {}
        if "getcrumb" in url:
            text = "Too Many Requests" if self.crumb_status == 429 else "crumb"
            return _response(url, self.crumb_status, text)
        if "/finance/search" in url:
            symbol = {APPLE: "AAPL", MICROSOFT: "MSFT"}.get(params["q"])
            return _response(url, 200, {"quotes": [{"symbol": symbol}] if symbol else []})
        if "fc.yahoo.com" in url or "guce" in url:
            return _response(url, 200, "")
        if "timeseries" in url:
            return _response(url, 200, {"timeseries": {"result": []}})
        symbol = params.get("symbol") or params.get("symbols")
        # without a crumb, Yahoo refuses quote requests
        status = 401 if self.crumb_status == 429 else self.status
        if status >= 400 and self.failing in ("", symbol):
            return _response(url, status, {"finance": {"error": {"code": str(status)}}})
        if "quoteSummary" in url:
            profile = {"sector": "Technology", "country": "United States"}
            return _response(url, 200, {"quoteSummary": {"result": [{"assetProfile": profile}]}})
        quote = {"symbol": symbol, "regularMarketPrice": 100.0, "currency": "EUR"}
        return _response(url, 200, {"quoteResponse": {"result": [quote]}})


@pytest.fixture
def yahoo(monkeypatch):
    """Install a FakeSession with the given behaviour into yfinance's shared client."""
    data = YfData()

    def install(**behaviour: object) -> None:
        monkeypatch.setattr(data, "_session", FakeSession(**behaviour))

    for name, value in [("_crumb", None), ("_cookie", None), ("_cookie_strategy", "basic")]:
        monkeypatch.setattr(data, name, value)
    # no reading or writing of the user's cookie cache
    monkeypatch.setattr(YfData, "_load_cookie_curlCffi", lambda self: False)
    monkeypatch.setattr(YfData, "_save_cookie_curlCffi", lambda self: False)
    YfData.cache_get.cache_clear()
    yield install
    YfData.cache_get.cache_clear()


def _lookup() -> pd.DataFrame:
    holdings = pd.DataFrame({"ISIN": [APPLE, MICROSOFT], "Name": ["Apple Inc", "Microsoft Corp"]})
    return get_infos_from_yahoo(holdings, pd.DataFrame(columns=["ISIN"]))


def test_healthy_fake_yahoo(yahoo):
    yahoo()
    assert _lookup()[["Symbol", "Standort"]].values.tolist() == [["AAPL", "United States"], ["MSFT", "United States"]]
    assert get_info_for("AAPL")["Price"] == 100.0


@pytest.mark.parametrize("behaviour", [{"crumb_status": 429}, {"status": 401}, {"status": 429}])
def test_refusal_stores_nothing_and_is_reported_as_rate_limiting(yahoo, behaviour, caplog):
    yahoo(**behaviour)
    assert _lookup().empty
    assert "rate limiting" in caplog.text
    with pytest.raises(RateLimitError, match=r"retry later"):
        get_info_for("AAPL")


def test_server_error_is_not_cached_and_the_next_holding_is_still_looked_up(yahoo):
    yahoo(status=500, failing="AAPL")
    assert _lookup()["ISIN"].tolist() == [MICROSOFT]


def test_server_error_on_the_price_is_not_blamed_on_the_ticker(yahoo):
    yahoo(status=500)
    with pytest.raises(DepotRiskError, match=r"AAPL.*500.*retry later") as error:
        get_info_for("AAPL")
    assert not isinstance(error.value, RateLimitError)


# yfinance reports a failed connection with an empty response (status 0) or with none at all
@pytest.mark.parametrize("response", [None, _response("", 0, "")])
def test_no_connection_is_not_blamed_on_the_ticker(yahoo, monkeypatch, response):
    def get(self: FakeSession, url: str, **kwargs: object) -> Response:
        raise ConnectionError("Could not resolve host", response=response)

    yahoo()
    monkeypatch.setattr(FakeSession, "get", get)
    with pytest.raises(DepotRiskError, match=r"Cannot reach Yahoo Finance.*connection"):
        get_info_for("AAPL")


def test_unknown_ticker_is_reported_as_missing_price(yahoo, tmp_path: pathlib.Path):
    yahoo(status=404)
    depot = pd.DataFrame({"ticker": ["NOPE.DE"], "01.01.2026": [1.0]})
    with pytest.raises(PipelineValidationError, match=r"No price found for tickers \['NOPE\.DE'\]"):
        enrich_with_market_data(depot, "01.01.2026")


def test_isin_is_stripped_and_upper_cased_before_the_lookup():
    holdings = pd.DataFrame({"ISIN": [" us0378331005 ", "cash"], "Name": ["Apple Inc", "Cash"]})
    with (
        patch("depot_risk_assessment.isin_cache.search_symbol", return_value=None) as search,
        patch("depot_risk_assessment.isin_cache.logger.debug") as debug,
    ):
        result = get_infos_from_yahoo(holdings, pd.DataFrame(columns=["ISIN"]))
    assert result["ISIN"].tolist() == [APPLE]
    assert search.call_args_list[0].args == (APPLE,)
    debug.assert_called_once()
    assert "cash" in debug.call_args.args[0]
