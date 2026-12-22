"""Stage 2: turn depot.csv + downloaded ETF compositions into depot_merged.csv (one row per underlying position)."""

import logging
import pathlib

import pandas as pd

from depot_risk_assessment.companies import display_names
from depot_risk_assessment.depot import (
    enrich_with_market_data,
    held_positions,
    read_depot,
    resolve_eval_date,
    split_etfs,
)
from depot_risk_assessment.etf_handling import read_compositions, scale_compositions
from depot_risk_assessment.isin_cache import LookupInterrupted, is_isin, normalize_isin
from depot_risk_assessment.labels import canonical_country, canonical_sector
from depot_risk_assessment.merge import merge_all_etfs
from depot_risk_assessment.settings import (
    DEPOT_PATH,
    DOWNLOADS_DIR,
    ISIN_CACHE_PATH,
    OUTPUT_PATH,
    UNRESOLVED_ETF_TYPE,
)
from depot_risk_assessment.ticker_config import EtfSource
from depot_risk_assessment.validation import PipelineValidationError, validate_columns, validate_value_balance

logger = logging.getLogger(__name__)

ISIN_CACHE_COLUMNS = ["ISIN", "Symbol", "Sektor", "Standort", "Name"]


def load_isin_cache(path: pathlib.Path) -> pd.DataFrame:
    if not path.exists():
        logger.info(f"No ISIN cache at {path} yet, starting with an empty one")
        return pd.DataFrame(columns=ISIN_CACHE_COLUMNS, dtype=object)
    # dtype=str: a column that is empty in the whole file (e.g. no symbol found yet) must stay a text column
    try:
        cache = pd.read_csv(path, header="infer", sep=",", dtype=str)
        validate_columns(cache, ["ISIN", "Symbol", "Sektor", "Standort"])
    except (ValueError, PipelineValidationError) as e:  # all errors of pandas for an unreadable file are ValueErrors
        raise PipelineValidationError(
            f"Cannot read the ISIN cache {path}: {e}. Delete the file, and the next run creates a new one."
        ) from e
    # earlier versions also stored rows for cash and currencies, which would be merged onto them forever
    cache["ISIN"] = cache["ISIN"].map(normalize_isin)
    cache = cache[cache["ISIN"].map(is_isin).astype(bool)].drop_duplicates(subset=["ISIN"])
    logger.info(f"Loaded {len(cache)} cached ISIN records from {path}")
    return cache


def save_isin_cache(cache: pd.DataFrame, path: pathlib.Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    cache[[c for c in ISIN_CACHE_COLUMNS if c in cache.columns]].to_csv(path, index=False, sep=",", encoding="utf-8")
    logger.info(f"Saved {len(cache)} ISIN records to {path}")


def single_positions(depot: pd.DataFrame, unresolved_etfs: list[str]) -> pd.DataFrame:
    """Everything that is not broken down into ETF constituents: stocks, crypto, ETCs and unresolved ETFs."""
    singles = depot[(depot["type"] != "etf") | depot["wkn"].isin(unresolved_etfs)]
    return pd.DataFrame(
        {
            "Emittententicker": singles["ticker"].str.split(".").str[0],
            "Name": singles["info"].str.upper(),
            "Sektor": canonical_sector(singles["Sektor"]),
            "Standort": canonical_country(singles["Standort"]),
            "Wert": singles["Wert"],
            "Type": singles["type"].replace("etf", UNRESOLVED_ETF_TYPE),
        }
    )


def _log_names_with_country(positions: pd.DataFrame) -> None:
    """A direct stock with a country in its name may be a company that a fund and Yahoo describe differently."""
    names = positions.loc[positions["Type"] != "ETF", "Name"]
    countries = names.str.extract(r" \(([^()]+)\)$")[0]
    with_country = sorted(names[countries.isin(positions["Standort"].dropna())].unique())
    if with_country:
        logger.info(
            f"The country was added to {with_country}, because another company has the same name. If it is the same "
            "company, set `Standort` in depot.csv to the country that the fund uses."
        )


def run_pipeline(
    ticker_config: dict[str, EtfSource],
    depot_path: pathlib.Path = DEPOT_PATH,
    isin_cache_path: pathlib.Path = ISIN_CACHE_PATH,
    downloads_dir: pathlib.Path = DOWNLOADS_DIR,
    output_path: pathlib.Path = OUTPUT_PATH,
    eval_date: str | None = None,
    strict: bool = False,
) -> pd.DataFrame:
    """Run the full processing stage and write the merged depot to output_path.

    eval_date: quantity column to use (DD.MM.YYYY); defaults to the latest one with values.
    strict: fail if a held ETF has no entry in ticker_config instead of keeping it as a single position.
    """
    depot = read_depot(depot_path)
    eval_date = resolve_eval_date(depot, eval_date)
    depot = held_positions(depot, eval_date)
    if depot.empty:
        raise PipelineValidationError(f"No position is held on {eval_date} (all quantities are empty or zero).")
    logger.info(f"Evaluating {len(depot)} positions held on {eval_date}")

    etf_config, unresolved = split_etfs(depot, ticker_config)
    if unresolved:
        message = (
            f"No composition config for ETFs {unresolved} in ticker_config.py; "
            "they are kept as single positions without look-through."
        )
        if strict:
            raise PipelineValidationError(message)
        logger.warning(message)

    # Read all files before the first request to Yahoo, so that a missing or invalid one is reported at once.
    compositions = read_compositions(etf_config, pathlib.Path(downloads_dir))
    isin_cache_path = pathlib.Path(isin_cache_path)
    isin_cache = load_isin_cache(isin_cache_path)

    depot = enrich_with_market_data(depot, eval_date)
    try:
        etf_positions, isin_cache, not_looked_up = merge_all_etfs(scale_compositions(compositions, depot), isin_cache)
    except LookupInterrupted as e:
        save_isin_cache(pd.concat([isin_cache, e.found], ignore_index=True), isin_cache_path)
        raise
    save_isin_cache(isin_cache, isin_cache_path)

    depot_merged = pd.concat([etf_positions, single_positions(depot, unresolved)], ignore_index=True)
    validate_value_balance(depot_merged["Wert"].sum(), depot["Wert"].sum(), context="the final depot merge")

    # The dashboard adds up by name: a stock must be called the same as a direct position and in the ETFs.
    depot_merged["Name"] = display_names(depot_merged)
    _log_names_with_country(depot_merged)

    output_path = pathlib.Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    depot_merged.to_csv(output_path, index=False, sep=",", encoding="utf-8", na_rep="NA")

    summary = depot_merged.groupby("Type")["Wert"].sum().sort_values(ascending=False)
    logger.info("Value by type:\n" + "\n".join(f"  {t:<24} €{v:>14,.2f}" for t, v in summary.items()))
    logger.info(f"Wrote {len(depot_merged)} positions (total €{depot_merged['Wert'].sum():,.2f}) to {output_path}")
    if len(not_looked_up) > 0:
        logger.warning(
            f"The result is incomplete: {len(not_looked_up)} holding(s) worth €{not_looked_up.sum():,.2f} could not be "
            "looked up on Yahoo. The same company may appear twice, and sectors or countries may be missing. "
            "Run `depot-risk process` later to complete it."
        )
    return depot_merged


if __name__ == "__main__":
    import sys

    from depot_risk_assessment.cli import main

    main(["process", *sys.argv[1:]])
