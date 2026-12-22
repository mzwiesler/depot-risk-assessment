import contextlib
import logging
from collections.abc import Iterator

import pandas as pd
import yfinance as yf
from yfinance.exceptions import YFRateLimitError

from depot_risk_assessment.errors import DepotRiskError

logger = logging.getLogger(__name__)

# Otherwise yfinance answers an HTTP error with an empty result, which would be cached as "no sector, no country".
yf.config.debug.hide_exceptions = False

_PRICE_KEYS = ["regularMarketPrice", "currentPrice", "open", "previousClose"]
_eur_rates: dict[str, float] = {"EUR": 1.0}
# Quote currencies that Yahoo reports in a minor unit: code -> (ISO currency, minor units per major unit)
_MINOR_UNITS = {"GBp": ("GBP", 100), "GBX": ("GBP", 100), "ILA": ("ILS", 100), "ZAc": ("ZAR", 100)}


class ExchangeRateError(DepotRiskError):
    pass


class RateLimitError(DepotRiskError):
    pass


def _http_status(error: Exception) -> int | None:
    # curl_cffi reports a failed connection with an empty response that has the status 0
    return getattr(getattr(error, "response", None), "status_code", None) or None


@contextlib.contextmanager
def _report_rate_limit() -> Iterator[None]:
    """Raise RateLimitError for a refusal. 401 is what Yahoo answers when it has not handed out a crumb."""
    message = "Yahoo Finance is rate limiting or refusing requests. Please retry later."
    try:
        yield
    except YFRateLimitError as e:
        raise RateLimitError(message) from e
    except Exception as e:
        if _http_status(e) in (401, 429):
            raise RateLimitError(message) from e
        raise


def _price_from(info: dict) -> float | None:
    for key in _PRICE_KEYS:
        value = info.get(key)
        if value:
            return float(value)
    return None


def _get_eur_rate(currency: str) -> float:
    """Return how many EUR one unit of `currency` is worth (cached per run)."""
    if currency not in _eur_rates:
        message = f"No exchange rate found for currency {currency} (Yahoo symbol {currency}EUR=X)"
        try:
            with _report_rate_limit():
                rate = _price_from(yf.Ticker(f"{currency}EUR=X").get_info())
        except RateLimitError:
            raise
        except Exception as e:
            raise ExchangeRateError(f"{message}: {e}") from e
        if rate is None:
            raise ExchangeRateError(message)
        _eur_rates[currency] = rate
        logger.info(f"Cached {currency}/EUR rate: {rate}")
    return _eur_rates[currency]


def get_ticker_info(ticker: str) -> dict:
    logger.debug(f"Getting info for {ticker}")
    with _report_rate_limit():
        info = yf.Ticker(ticker).get_info()
    logger.debug(f"Info for {ticker} received")
    return info


def search_quote(query: str) -> dict | None:
    """Return Yahoo's best match for an ISIN or a name (symbol, shortname, exchDisp, ...), or None."""
    message = f"Yahoo search for {query!r} failed"
    try:
        with _report_rate_limit():
            search = yf.Search(query, max_results=1, news_count=0)
    except RateLimitError:
        raise
    except Exception as e:
        raise DepotRiskError(f"{message}: {e}") from e
    # yfinance hides broken answers as an empty result, which must not be mistaken for "no match"
    if "quotes" not in search.response:
        raise DepotRiskError(f"{message}: the answer has no result list")
    return search.quotes[0] if search.quotes else None


def search_symbol(query: str) -> str | None:
    quote = search_quote(query)
    return quote["symbol"] if quote else None


def get_info_for(ticker: str) -> dict[str, str | float | None]:
    """Fetch the current price in EUR plus sector and country for a Yahoo symbol. Price is NaN on failure."""
    try:
        info = get_ticker_info(ticker)
        price = _price_from(info)
        if price is None:
            raise ValueError("no price fields in Yahoo response")

        currency = info.get("currency") or "EUR"
        if currency in _MINOR_UNITS:
            currency, divisor = _MINOR_UNITS[currency]
            price = price / divisor
        if currency != "EUR":
            price = price * _get_eur_rate(currency)
    except (ExchangeRateError, RateLimitError):
        raise  # not a problem with the ticker
    except Exception as e:
        status = _http_status(e)
        if status is None and isinstance(e, OSError):  # what all network errors are derived from
            raise DepotRiskError(f"Cannot reach Yahoo Finance. Please check your network connection. ({e})") from e
        if status not in (None, 404):  # 404: Yahoo does not know the ticker
            raise DepotRiskError(f"Yahoo Finance failed for {ticker} (HTTP {status}). Please retry later.") from e
        logger.error(f"Failed to get price for {ticker}: {e}")
        return {"Price": float("nan"), "Sektor": None, "Standort": None}

    logger.info(f"Price for {ticker}: €{price:,.2f}")
    return {
        "Price": price,
        "Sektor": info.get("sector", None),
        "Standort": info.get("country", None),
    }


def get_infos_for(tickers: list[str]) -> pd.DataFrame:
    return pd.DataFrame([get_info_for(ticker) for ticker in tickers], columns=["Price", "Sektor", "Standort"])
