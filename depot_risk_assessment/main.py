"""Stage 2: turn depot.csv + downloaded ETF compositions into depot_merged.csv (one row per underlying position)."""

import logging
import pathlib

import pandas as pd

from depot_risk_assessment.dataframe_ops import prepare_single_type
from depot_risk_assessment.depot import (
    enrich_with_market_data,
    held_positions,
    read_depot,
    resolve_eval_date,
    split_etfs,
)
from depot_risk_assessment.etf_handling import ETFHandler
from depot_risk_assessment.isin_cache import is_isin, normalize_isin
from depot_risk_assessment.mapping import sector_mapping
from depot_risk_assessment.merge import merge_all_etfs
from depot_risk_assessment.settings import (
    DEPOT_PATH,
    DOWNLOADS_DIR,
    ISIN_CACHE_PATH,
    OUTPUT_PATH,
    UNRESOLVED_ETF_TYPE,
)
from depot_risk_assessment.validation import PipelineValidationError, validate_etf, validate_value_balance

logger = logging.getLogger(__name__)

ISIN_CACHE_COLUMNS = ["ISIN", "Symbol", "Sektor", "Standort", "Name"]


def load_isin_cache(path: pathlib.Path) -> pd.DataFrame:
    if not path.exists():
        logger.info(f"No ISIN cache at {path} yet, starting with an empty one")
        return pd.DataFrame(columns=ISIN_CACHE_COLUMNS, dtype=object)
    # dtype=str: a column that is empty in the whole file (e.g. no symbol found yet) must stay a text column
    cache = pd.read_csv(path, header="infer", sep=",", dtype=str)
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
    frames = []
    for position_type in sorted(t for t in depot["type"].unique() if t != "etf"):
        frames.append(prepare_single_type(depot, position_type))
    if unresolved_etfs:
        etfs = prepare_single_type(depot[depot["wkn"].isin(unresolved_etfs)], "etf")
        etfs["Type"] = UNRESOLVED_ETF_TYPE
        frames.append(etfs)
    return pd.concat(frames, axis=0) if frames else pd.DataFrame()


def run_pipeline(
    ticker_config: dict[str, dict[str, str]],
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

    depot = enrich_with_market_data(depot, eval_date)

    etf_handler = ETFHandler.from_dict(etf_config, str(downloads_dir), depot, sector_mapping)
    validate_etf(etf_handler, depot.loc[depot["wkn"].isin(etf_config), "Wert"].sum())

    isin_cache = load_isin_cache(pathlib.Path(isin_cache_path))
    etf_positions, isin_cache = merge_all_etfs(etf_handler, isin_cache)
    save_isin_cache(isin_cache, pathlib.Path(isin_cache_path))

    depot_merged = pd.concat([etf_positions, single_positions(depot, unresolved)], axis=0, ignore_index=True)
    validate_value_balance(depot_merged["Wert"].sum(), depot["Wert"].sum(), tolerance=1.0, context="final depot merge")

    depot_merged["Name"] = depot_merged.groupby(by=["Emittententicker", "Sektor", "Standort"], dropna=False)[
        "Name"
    ].transform("first")

    output_path = pathlib.Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    depot_merged.to_csv(output_path, index=False, sep=",", encoding="utf-8", na_rep="NA")

    summary = depot_merged.groupby("Type")["Wert"].sum().sort_values(ascending=False)
    logger.info("Value by type:\n" + "\n".join(f"  {t:<24} €{v:>14,.2f}" for t, v in summary.items()))
    logger.info(f"Wrote {len(depot_merged)} positions (total €{depot_merged['Wert'].sum():,.2f}) to {output_path}")
    return depot_merged


if __name__ == "__main__":
    import sys

    from depot_risk_assessment.cli import main

    main(["process", *sys.argv[1:]])
