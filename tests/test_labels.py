"""Tests for the canonical sector and country names."""

import pandas as pd
import pytest

from depot_risk_assessment.labels import CASH_SECTOR, build_index, canonical_country, canonical_sector

SECTORS = {
    # canonical: iShares, GICS, Yahoo, Xtrackers and the older Amundi names
    "IT": ["IT", "Information Technology", "Technology", "Informationstechnologie"],
    "Finanzwesen": ["Finanzwesen", "Financials", "Financial Services", "Finanzen", "Finanzdienstleistungen"],
    "Gesundheitsversorgung": ["Health Care", "Healthcare", "Gesundheitswesen"],
    "Industrie": ["Industrials", "Industrieunternehmen"],
    "Zyklische Konsumgüter": ["Consumer Discretionary", "Consumer Cyclical", "Nicht-Basiskonsumgüter"],
    "Nichtzyklische Konsumgüter": ["Consumer Staples", "Consumer Defensive", "Basiskonsumgüter"],
    "Kommunikation": ["Communication Services", "Kommunikationsdienste", "Kommunikationsdienstleistungen"],
    "Materialien": ["Materials", "Basic Materials", "Material", "Werkstoffe"],
    "Versorger": ["Utilities", "Versorgungsunternehmen"],
    "Energie": ["Energy"],
    "Immobilien": ["Real Estate"],
    "Barmittel & Derivate": ["Barmittel & Derivate"],
}

COUNTRIES = {
    # MSCI developed markets
    "Australien": ["Australia"],
    "Belgien": ["Belgium"],
    "Dänemark": ["Denmark"],
    "Deutschland": ["Germany"],
    "Finnland": ["Finland"],
    "Frankreich": ["France"],
    "Hongkong": ["Hong Kong", "Hong Kong SAR"],
    "Irland": ["Ireland"],
    "Israel": ["Israel"],
    "Italien": ["Italy"],
    "Japan": ["Japan"],
    "Kanada": ["Canada"],
    "Neuseeland": ["New Zealand", "NEW_ZEALAND"],
    "Niederlande": ["Netherlands", "The Netherlands"],
    "Norwegen": ["Norway"],
    "Österreich": ["Austria"],
    "Portugal": ["Portugal"],
    "Schweden": ["Sweden"],
    "Schweiz": ["Switzerland"],
    "Singapur": ["Singapore"],
    "Spanien": ["Spain"],
    "Vereinigte Staaten": ["United States", "United States of America", "USA", "Vereinigte Staaten von Amerika"],
    "Vereinigtes Königreich": ["United Kingdom", "UK", "Great Britain", "Großbritannien", "Großbritannien (UK)"],
    # MSCI emerging markets
    "Ägypten": ["Egypt"],
    "Brasilien": ["Brazil"],
    "Chile": ["Chile"],
    "China": ["Volksrepublik China"],
    "Griechenland": ["Greece"],
    "Indien": ["India"],
    "Indonesien": ["Indonesia"],
    "Kolumbien": ["Colombia"],
    "Korea": ["South Korea", "Südkorea", "Süd Korea", "Republik Korea", "Korea, Republik", "Republic of Korea"],
    "Kuwait": ["Kuwait"],
    "Malaysia": ["Malaysia"],
    "Mexiko": ["Mexico"],
    "Peru": ["Peru"],
    "Philippinen": ["Philippines"],
    "Polen": ["Poland"],
    "Qatar": ["Katar"],
    "Saudi-Arabien": ["Saudi Arabia"],
    "Südafrika": ["South Africa"],
    "Taiwan": ["Taiwan"],
    "Thailand": ["Thailand"],
    "Tschechien": ["Czech Republic", "Czechia", "Tschechische Republik"],
    "Türkei": ["Turkey", "Türkiye", "Turkiye"],
    "Ungarn": ["Hungary"],
    "Vereinigte Arabische Emirate": ["United Arab Emirates", "UAE", "Ver. Arabische Emirate", "VAE"],
    # places of incorporation, and the two values that are no country
    "Bermuda": ["Bermudas"],
    "Guernsey": ["Guernsey"],
    "Jersey": ["Jersey"],
    "Kaimaninseln": ["Cayman Islands", "Kaiman Inseln"],
    "Kasachstan": ["Kazakhstan"],
    "Luxemburg": ["Luxembourg"],
    "Rumänien": ["Romania"],
    "Uruguay": ["Uruguay"],
    "Europäische Union": ["European Union"],
    "Supranational": ["Supranationals"],
}


def _pairs(table: dict[str, list[str]]) -> list[tuple[str, str]]:
    return [(alias, canonical) for canonical, aliases in table.items() for alias in [canonical, *aliases]]


@pytest.mark.parametrize(("function", "table"), [(canonical_sector, SECTORS), (canonical_country, COUNTRIES)])
def test_provider_labels_get_one_canonical_name(function, table, caplog):
    aliases, expected = zip(*_pairs(table), strict=True)
    assert function(pd.Series(aliases)).tolist() == list(expected)
    assert caplog.text == ""


def test_the_cash_sector_is_a_canonical_name(caplog):
    assert canonical_sector(pd.Series([CASH_SECTOR])).tolist() == [CASH_SECTOR]
    assert caplog.text == ""


def test_case_and_whitespace_do_not_matter():
    labels = pd.Series(["Zyklische Konsumgüter\xa0", " ZYKLISCHE KONSUMGÜTER", "information technology"])
    assert canonical_sector(labels).tolist() == ["Zyklische Konsumgüter", "Zyklische Konsumgüter", "IT"]
    assert canonical_country(pd.Series(["GERMANY", "Hong\xa0Kong "])).tolist() == ["Deutschland", "Hongkong"]


@pytest.mark.parametrize("function", [canonical_sector, canonical_country])
def test_missing_markers_become_missing(function, caplog):
    result = function(pd.Series(["", " ", "\xa0", "-", "nan", "unbekannt", "Unbekannt", "None", None, float("nan")]))
    assert result.isna().all()
    assert caplog.text == ""


def test_unknown_values_are_kept_and_logged_once_per_call(caplog):
    result = canonical_country(pd.Series(["Atlantis", "Germany", "Atlantis ", "Lummerland"], index=[3, 5, 7, 9]))
    assert result.to_dict() == {3: "Atlantis", 5: "Deutschland", 7: "Atlantis", 9: "Lummerland"}
    assert [r.getMessage() for r in caplog.records] == [
        "Unknown country names (add them to mappings.toml): ['Atlantis', 'Lummerland']"
    ]


@pytest.mark.parametrize("empty", [[], [None, None], [float("nan")] * 2])
def test_a_column_without_any_label_stays_a_text_column(empty):
    result = canonical_sector(pd.Series(empty, dtype=object if not empty else None))
    assert result.dtype == "str"
    assert result.isna().tolist() == [True] * len(empty)


@pytest.mark.parametrize(
    "table", [{"A": ["x"], "B": ["X "]}, {"A": ["B"], "B": []}, {"A": ["x", "x"]}, {"A": ["unbekannt"]}]
)
def test_an_alias_listed_twice_raises(table):
    with pytest.raises(ValueError, match=r"mappings\.toml"):
        build_index(table)
