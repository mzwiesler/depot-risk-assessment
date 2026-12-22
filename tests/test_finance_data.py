"""Tests for price conversion in finance_data, with Yahoo mocked out."""

from unittest.mock import patch

import pytest

from depot_risk_assessment.finance_data import get_info_for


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
