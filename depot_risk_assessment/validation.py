import pandas as pd

from depot_risk_assessment.errors import DepotRiskError


class PipelineValidationError(DepotRiskError):
    pass


def validate_value_balance(actual: float, expected: float, tolerance: float = 0.01, context: str = "") -> None:
    if not abs(actual - expected) <= tolerance:  # also true for NaN
        raise PipelineValidationError(
            f"Value mismatch{' in ' + context if context else ''}: "
            f"expected {expected:.2f}, got {actual:.2f} (delta={abs(actual - expected):.2f})"
        )


def validate_columns(df: pd.DataFrame, required: list[str], context: str = "") -> None:
    missing = set(required) - set(df.columns)
    if missing:
        raise PipelineValidationError(f"Missing required columns{' in ' + context if context else ''}: {missing}")
