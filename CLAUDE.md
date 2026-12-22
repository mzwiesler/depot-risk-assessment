# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Depot Risk Assessment harmonizes the underlying stocks across a portfolio (including ETFs and funds) to provide a consolidated risk overview, visualized via a Streamlit dashboard. The pipeline runs in two stages: (1) download ETF composition files from provider websites, then (2) process and merge them into a unified dataset.

## Commands

The project uses `uv` for dependency management and a `.venv` virtual environment. `uv sync` installs the
`depot-risk` CLI (`depot_risk_assessment/cli.py`), the single entry point for the whole flow.

```bash
uv sync                          # install deps + dev tools (pytest, ruff)
uv run depot-risk check          # offline status: eval date, which ETFs are configured/downloaded, next step
uv run depot-risk download       # stage 1: fetch ETF composition files into ./downloads/ (held ETFs only; --all)
uv run depot-risk process        # stage 2: prices + look-through -> ./data/depot_merged.csv (--eval-date, --strict)
uv run depot-risk dashboard      # streamlit dashboard on ./data/depot_merged.csv
uv run depot-risk run            # download + process + dashboard (--skip-download, --no-dashboard)
uv run depot-risk lookup QUERY…  # Yahoo symbol for ISIN / name, not WKN (exit 1 if one is not found)

uv run pytest                    # offline; `-m live` runs the network tests
uv run ruff check .
uv run ruff format .
```

`python -m depot_risk_assessment.main` / `.download_main` still work and forward to `process` / `download`.

## Architecture

### Two-stage pipeline

**Stage 1 — Download** (`download_main.download_compositions`): dispatches each `ticker_config` entry to a
provider-specific downloader — Selenium (`download_amundi.py`, `download_invesco.py`, `download_hanetf.py`, also used
for xtrackers) or a direct HTTP GET (iShares). XLSX files are converted to CSV via `xslx_helper.py`. Failures are
collected and raised as one `DownloadError`; the previous file of a failed ETF is kept.

**Stage 2 — Process** (`main.run_pipeline`):
1. `depot.py`: read `depot.csv`, resolve the eval date (latest `DD.MM.YYYY` column with values unless given), keep
   rows with quantity > 0, split held ETFs into configured (in `ticker_config`) and unconfigured.
2. `finance_data.py`: Yahoo price (converted to EUR), sector, country per ticker; missing prices fail loudly.
3. `etf_handling.load_etf_holdings` reads each configured ETF's composition via its provider (`providers/`) and
   returns one frame per ETF with the columns `schemas.HOLDING_COLUMNS`, scaled to the position's EUR value.
4. `merge.merge_all_etfs` concatenates them and sums up rows of the same company: first by ISIN, then by ticker, then
   by name (`companies.py`). After the ISIN step it looks up holdings that still have no ticker on Yahoo (cached in
   `isin_information.csv`). Each label is the first known one, starting at the largest position. `Type = "ETF"`.
5. `main.single_positions`: non-ETF rows (aktie, krypto, etc, …) and unconfigured ETFs
   (`Type = "ETF (nicht aufgelöst)"`) stay one position each. `companies.display_names` then gives every company one
   `Name`, because the dashboard adds up by name.

Output columns: `schemas.OUTPUT_COLUMNS`. Values are never rounded, that is up to the display; the sum is checked per
ETF, after the merge and at the end (`validation.validate_value_balance`).

### Supporting modules

- **`cli.py`**: argparse subcommands; user-fixable errors (`errors.DepotRiskError`, `FileNotFoundError`) are printed
  without a traceback.
- **`settings.py`**: default paths (relative to the repo root).
- **`ticker_config.py`**: Dict mapping WKN → `{editor, url, file_name}`. Add new ETFs here.
- **`finance_data.py`** + **`isin_cache.py`**: all Yahoo access (yfinance). Rate limiting and refusals (401/429) raise
  `RateLimitError`; yfinance's `hide_exceptions` is off so that HTTP errors never look like an empty answer.
  An ISIN without a Yahoo match is cached with an empty `Symbol`, so it is not searched again.
- **`companies.py`**: the only place that decides whether two rows are the same company, for the merge and for the final
  names. Candidates have the same normalized ticker and country, or the same name. They are different companies if both
  sectors are known and differ, and also the first words of their names (same ticker) or both known countries (same
  name). A row with unknown labels is added only if there is one company to choose from. Different companies with the
  same name get their country: `EQT (Schweden)`.
  Known gap: a direct stock under a foreign listing whose symbol is the ticker of another company in the same country
  takes over that company's name if both are in the same sector, e.g. `BCO.DE` (Boeing) and `BCO` (Brink's), or if one
  sector is unknown.
- **`labels.py`** + **`mappings.toml`** (in the package): one canonical German name per sector and country, with the
  names that providers and Yahoo use as aliases. Unknown names are kept and logged; add them to `mappings.toml`.
- **`providers/`**: one class per provider with `read()` + `normalize()`, self-registered in `_base._REGISTRY`.
- **`validation.py`**: `PipelineValidationError` and the checks for required columns and for the value balance.

pandas is 3.x: an all-empty CSV column is read as float unless `dtype=str` is given, and writing strings into it
fails. Tests turn warnings raised by this package into errors (`pyproject.toml`).

### Adding a new ETF provider

1. Add a downloader module (`download_<provider>.py`) and register it in `editor_download_functions`
   (`download_main.py`).
2. Add `providers/<provider>.py` and import it in `providers/__init__.py`. `read()` loads the file; `normalize()`
   renames its columns to `Name`, `Gewichtung`, `ISIN` and/or `Emittententicker`, and `Sektor`/`Standort` if the file
   has them, and ends in `to_holdings()`, which does the rest (canonical labels, missing markers, scaling).
   Nothing else depends on the provider.
3. Add a file and its expected holdings to `tests/test_providers.py`. Add unknown sector or country names to
   `mappings.toml`.

### Data files

- `./data/depot.csv`: Input — user holdings (gitignored; template in `data/depot.example.csv`).
- `./data/isin_information.csv`: Cache of ISIN → Symbol/Sektor/Standort from Yahoo (created on first run).
- `./data/depot_merged.csv`: Output — unified position list consumed by the dashboard.
- `./downloads/`: ETF composition CSVs (gitignored). A download replaces a file only on success and leaves
  everything else in the folder alone.
