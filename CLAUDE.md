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

**Stage 1 — Download** (`download_main.download_compositions`): the provider of each `ticker_config` entry downloads the
composition in its own format to `downloads/<WKN><suffix>`: plain HTTP, only Invesco needs Chrome (Selenium). The new
file replaces the previous one only if the provider can `read()` it, which raises for any other kind of file and for an
incomplete composition (the weights do not add up). Failures are collected and raised as one `DownloadError`.

**Stage 2 — Process** (`main.run_pipeline`):
1. `depot.py`: read `depot.csv`, resolve the eval date (latest `DD.MM.YYYY` column with values unless given), keep
   rows with quantity > 0, split held ETFs into configured (in `ticker_config`) and unconfigured.
2. `etf_handling.read_compositions` reads each configured ETF's composition with `read()` of its provider, before any
   request to Yahoo, so that a missing or invalid file is reported at once.
3. `finance_data.py`: Yahoo price (converted to EUR), sector, country per ticker; missing prices fail loudly.
   `etf_handling.scale_compositions` then returns one frame per ETF with the columns `schemas.HOLDING_COLUMNS`,
   scaled to the position's EUR value (`to_holdings`). Cash, currency forwards and futures get the sector
   `Barmittel & Derivate` and no ticker, ISIN or country. Invesco does not mark them, so there it is every holding
   without an ISIN; a log line names them.
4. `merge.merge_all_etfs` concatenates them and sums up rows of the same company: first by ISIN, then by ticker, then
   by name (`companies.py`). After the ISIN step it looks up holdings that still have no ticker on Yahoo (cached in
   `isin_information.csv`, also after Ctrl+C); the last log line warns about those that Yahoo gave no answer for. Each
   label is the first known one, starting at the largest position. `Type = "ETF"`.
5. `main.single_positions`: non-ETF rows (aktie, krypto, etc, …) and unconfigured ETFs
   (`Type = "ETF (nicht aufgelöst)"`) stay one position each. `companies.display_names` then gives every company one
   `Name`, because the dashboard adds up by name.

Output columns: `schemas.OUTPUT_COLUMNS`. Values are never rounded, that is up to the display; the sum is checked per
ETF, after the merge and at the end (`validation.validate_value_balance`).

### Supporting modules

- **`cli.py`**: argparse subcommands; user-fixable errors (`errors.DepotRiskError`, `OSError`) and Ctrl+C are reported
  without a traceback. The dashboard only listens on localhost.
- **`dashboard.py`** + **`dashboard_data.py`**: the Streamlit page, and the pure functions behind it (reading the
  output CSV, filters, breakdowns, one row per `Name`). Only the page imports Streamlit.
- **`settings.py`**: default paths (relative to the repo root).
- **`ticker_config.py`**: Dict mapping WKN → `EtfSource(provider, source_id)`. Add new ETFs here; the README explains
  what `source_id` is for each provider.
- **`finance_data.py`** + **`isin_cache.py`**: all Yahoo access (yfinance). Rate limiting and refusals (401/429) raise
  `RateLimitError`; yfinance's `hide_exceptions` is off so that HTTP errors never look like an empty answer.
  An ISIN without a Yahoo match is cached with an empty `Symbol`, so it is not searched again.
- **`companies.py`**: the only place that decides whether two rows are the same company, for the merge and for the final
  names. Candidates have the same normalized ticker and country, or the same name. They are different companies if both
  sectors are known and differ, and also the first words of their names (same ticker) or both known countries (same
  name). A row with unknown labels is added only if there is one company to choose from. Different companies with the
  same name get their country: `EQT (Schweden)`.
  Known gaps:
  - A direct stock under a foreign listing whose symbol is the ticker of another company in the same country takes over
    that company's name if both are in the same sector, e.g. `BCO.DE` (Boeing) and `BCO` (Brink's), or if one sector is
    unknown.
  - A direct stock and the same stock in a fund stay two companies if both its sector and its country at Yahoo differ
    from the ones of the fund: Garmin, Amcor, Smurfit Westrock. If they have the same name, they get their country, and
    the pipeline logs that. Setting `Standort` in `depot.csv` to the country that the fund uses joins the two.
- **`labels.py`** + **`mappings.toml`** (in the package): one canonical German name per sector and country, with the
  names that providers and Yahoo use as aliases. Unknown names are kept and logged; add them to `mappings.toml`.
- **`providers/`**: one module per provider with `name`, `suffix`, `download()` and `read()` (`_base.Provider`), listed
  in `providers/__init__.py`. Shared: `_http.fetch` (all HTTP requests), `_files` (CSV and XLSX; finds the header row by
  the column names and raises `DepotRiskError` for any other file) and `_base.to_holdings`.
- **`validation.py`**: `PipelineValidationError` and the checks for required columns and for the value balance.

pandas is 3.x: an all-empty CSV column is read as float unless `dtype=str` is given, and writing strings into it
fails. Tests turn warnings raised by this package into errors (`pyproject.toml`).

### Adding a new ETF provider

1. Add `providers/<provider>.py` and list it in `providers/__init__.py`; nothing else depends on the provider.
   `download()` saves the file as it is. `read()` returns the columns `Name`, `Gewichtung` (on any scale), `ISIN` and/or
   `Emittententicker`, and `Sektor`/`Standort` if the file has them; give cash and derivatives the sector `CASH_SECTOR`.
   It must raise for an incomplete file (`_files.check_total`), because `to_holdings()` scales whatever it gets to the
   value of the ETF. That function also does the rest (canonical labels, missing markers).
2. Add a writer for its format to `tests/compositions.py`, a file with the expected holdings to
   `tests/test_providers.py` and the provider to `HTTP_PROVIDERS` in `tests/test_download.py` (mocked and `live` tests).
3. Explain its `source_id` in the README. Add unknown sector or country names to `mappings.toml`.

### Data files

- `./data/depot.csv`: Input — user holdings (gitignored; template in `data/depot.example.csv`).
- `./data/isin_information.csv`: Cache of ISIN → Symbol/Sektor/Standort from Yahoo (created on first run).
- `./data/depot_merged.csv`: Output — unified position list consumed by the dashboard.
- `./downloads/`: ETF compositions as `<WKN><suffix>` in the format of the provider (gitignored). A download replaces a
  file only on success and leaves everything else in the folder alone.
