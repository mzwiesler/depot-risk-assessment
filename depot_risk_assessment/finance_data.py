import logging

import pandas as pd
import yfinance as yf

from depot_risk_assessment.errors import DepotRiskError

logger = logging.getLogger(__name__)

_PRICE_KEYS = ["regularMarketPrice", "currentPrice", "open", "previousClose"]
_eur_rates: dict[str, float] = {"EUR": 1.0}
# Quote currencies that Yahoo reports in a minor unit: code -> (ISO currency, minor units per major unit)
_MINOR_UNITS = {"GBp": ("GBP", 100), "GBX": ("GBP", 100), "ILA": ("ILS", 100), "ZAc": ("ZAR", 100)}


class ExchangeRateError(DepotRiskError):
    pass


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
            rate = _price_from(yf.Ticker(f"{currency}EUR=X").get_info())
        except Exception as e:
            raise ExchangeRateError(f"{message}: {e}") from e
        if rate is None:
            raise ExchangeRateError(message)
        _eur_rates[currency] = rate
        logger.info(f"Cached {currency}/EUR rate: {rate}")
    return _eur_rates[currency]


def get_ticker_info(ticker: str) -> dict:
    logger.debug(f"Getting info for {ticker}")
    info = yf.Ticker(ticker).get_info()
    logger.debug(f"Info for {ticker} received")
    return info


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
    except ExchangeRateError:
        raise  # not a problem with the ticker
    except Exception as e:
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
