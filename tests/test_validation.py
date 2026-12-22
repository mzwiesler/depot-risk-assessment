import pandas as pd
import pytest

from depot_risk_assessment.validation import (
    PipelineValidationError,
    validate_columns,
    validate_value_balance,
)


class TestValidateValueBalance:
    def test_passes_within_tolerance(self):
        # Should not raise when delta is within the given tolerance (the default is 0.01)
        validate_value_balance(100.5, 100.0, tolerance=1.0)

    def test_passes_at_exact_match(self):
        validate_value_balance(100.0, 100.0)

    def test_raises_outside_tolerance(self):
        with pytest.raises(PipelineValidationError):
            validate_value_balance(102.0, 100.0, tolerance=1.0)

    def test_raises_with_context_in_message(self):
        with pytest.raises(PipelineValidationError, match="my context"):
            validate_value_balance(200.0, 100.0, tolerance=1.0, context="my context")

    def test_passes_at_tolerance_boundary(self):
        # delta == tolerance should not raise (strictly greater than triggers error)
        validate_value_balance(101.0, 100.0, tolerance=1.0)

    def test_a_missing_value_is_not_balanced(self):
        with pytest.raises(PipelineValidationError):
            validate_value_balance(float("nan"), 100.0)


class TestValidateColumns:
    def test_passes_when_all_columns_present(self):
        df = pd.DataFrame({"Name": ["A"], "Wert": [1.0], "Sektor": ["Tech"]})
        validate_columns(df, ["Name", "Wert", "Sektor"])

    def test_raises_when_column_missing(self):
        df = pd.DataFrame({"Name": ["A"], "Wert": [1.0]})
        with pytest.raises(PipelineValidationError):
            validate_columns(df, ["Name", "Wert", "Sektor"])

    def test_raises_with_missing_column_name_in_message(self):
        df = pd.DataFrame({"Name": ["A"]})
        with pytest.raises(PipelineValidationError, match="Wert"):
            validate_columns(df, ["Name", "Wert"])

    def test_passes_with_extra_columns(self):
        df = pd.DataFrame({"Name": ["A"], "Wert": [1.0], "Extra": ["x"]})
        validate_columns(df, ["Name", "Wert"])
