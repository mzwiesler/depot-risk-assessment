"""One module per ETF provider, see Provider for what it has to offer. Nothing else depends on the provider."""

from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.providers import amundi, hanetf, invesco, ishares, xtrackers
from depot_risk_assessment.providers._base import Provider, to_holdings

__all__ = ["Provider", "get_provider", "to_holdings"]

_PROVIDERS: dict[str, Provider] = {module.name: module for module in [amundi, hanetf, invesco, ishares, xtrackers]}


def get_provider(name: str) -> Provider:
    if name not in _PROVIDERS:
        raise DepotRiskError(f"Unknown provider {name!r} in ticker_config.py. Available: {', '.join(_PROVIDERS)}")
    return _PROVIDERS[name]
