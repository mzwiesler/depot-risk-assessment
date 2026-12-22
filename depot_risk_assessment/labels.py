"""One canonical (German) name per sector and country, whatever the provider or Yahoo calls it."""

import logging
import tomllib
from collections.abc import Iterable
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

_MISSING = ["", "-", "nan", "none", "unbekannt"]


def fold_text(text: str) -> str:
    """Text for comparisons: case and additional spaces do not matter, a no-break space (iShares) is a space."""
    return " ".join(text.split()).casefold()


def build_index(table: dict[str, list[str]], missing: Iterable[str] = _MISSING) -> dict[str, str | None]:
    """Turn {canonical: [alias, ...]} into a lookup by alias. Missing markers map to None."""
    index: dict[str, str | None] = dict.fromkeys(missing)
    for canonical, aliases in table.items():
        for alias in [canonical, *aliases]:
            if fold_text(alias) in index:
                raise ValueError(f"mappings.toml: {alias!r} is listed twice or is a marker for a missing value")
            index[fold_text(alias)] = canonical
    return index


_tables = tomllib.loads((Path(__file__).parent / "mappings.toml").read_text(encoding="utf-8"))
_SECTORS = build_index(_tables["sectors"])
_COUNTRIES = build_index(_tables["countries"], missing=[*_MISSING, "cash"])  # HANetf: country "Cash"


def _canonical(labels: pd.Series, index: dict[str, str | None], kind: str) -> pd.Series:
    names = {label: " ".join(str(label).split()) for label in labels.dropna().unique()}
    unknown = sorted({name for name in names.values() if fold_text(name) not in index})
    if unknown:
        logger.warning(f"Unknown {kind} names (add them to mappings.toml): {unknown}")
    return labels.map({label: index.get(fold_text(name), name) for label, name in names.items()}).astype("str")


def canonical_sector(labels: pd.Series) -> pd.Series:
    """Map sector labels to their canonical name. Unknown ones are kept, markers like "-" become missing."""
    return _canonical(labels, _SECTORS, "sector")


def canonical_country(labels: pd.Series) -> pd.Series:
    """Map country labels to their canonical name. Unknown ones are kept, markers like "-" become missing."""
    return _canonical(labels, _COUNTRIES, "country")
