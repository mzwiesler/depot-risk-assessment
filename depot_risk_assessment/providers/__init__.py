# Import providers to trigger self-registration
import depot_risk_assessment.providers.amundi
import depot_risk_assessment.providers.hanetf
import depot_risk_assessment.providers.invesco
import depot_risk_assessment.providers.ishares
import depot_risk_assessment.providers.xtrackers  # noqa: F401
from depot_risk_assessment.providers._base import ETFProvider, get_provider, register, to_holdings  # noqa: F401
