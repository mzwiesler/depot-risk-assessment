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
3. `ETFHandler.from_dict` reads each configured ETF's composition via its provider (`providers/`) and scales weights
   to the position's EUR value.
4. `merge.merge_all_etfs`: ISIN-keyed providers are merged and enriched from Yahoo (cached in
   `isin_information.csv`), then outer-merged with ticker-keyed iShares data. `Type = "ETF"`.
5. Non-ETF rows (aktie, krypto, etc, …) and unconfigured ETFs (`Type = "ETF (nicht aufgelöst)"`) become single
   positions via `prepare_single_type`. Value balance is validated after every merge.

Output columns: `Emittententicker`, `Name`, `Sektor`, `Standort`, `Wert`, `Type`.

### Supporting modules

- **`cli.py`**: argparse subcommands; user-fixable errors (`errors.DepotRiskError`, `FileNotFoundError`) are printed
  without a traceback.
- **`settings.py`**: default paths (relative to the repo root).
- **`ticker_config.py`**: Dict mapping WKN → `{editor, url, file_name}`. Add new ETFs here.
- **`finance_data.py`** + **`isin_cache.py`**: all Yahoo access (yfinance). Rate limiting and refusals (401/429) raise
  `RateLimitError`; yfinance's `hide_exceptions` is off so that HTTP errors never look like an empty answer.
  An ISIN without a Yahoo match is cached with an empty `Symbol`, so it is not searched again.
- **`mapping.py`** + **`mappings.toml`** (in the package): country/sector normalization. Unmapped values are logged.
- **`providers/`**: one class per provider with `read()` + `normalize()`, self-registered in `_base._REGISTRY`.
- **`validation.py`**: `PipelineValidationError` checks that values balance across merges.

pandas is 3.x: an all-empty CSV column is read as float unless `dtype=str` is given, and writing strings into it
fails. Tests turn warnings raised by this package into errors (`tests/conftest.py`).

### Adding a new ETF provider

1. Add a downloader module (`download_<provider>.py`) and register it in `editor_download_functions`
   (`download_main.py`).
2. Add `providers/<provider>.py` with `read()`/`normalize()` ending in `_finalize()`, and import it in
   `providers/__init__.py`.
3. Add a fixture-based test in `tests/test_providers.py`.

### Data files

- `./data/depot.csv`: Input — user holdings (gitignored; template in `data/depot.example.csv`).
- `./data/isin_information.csv`: Cache of ISIN → Symbol/Sektor/Standort from Yahoo (created on first run).
- `./data/depot_merged.csv`: Output — unified position list consumed by the dashboard.
- `./downloads/`: ETF composition CSVs (gitignored). A download replaces a file only on success and leaves
  everything else in the folder alone.
