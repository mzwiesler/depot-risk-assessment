# Depot Risk Assessment

Harmonize the underlying stocks for a given depot (incl. ETFs and funds) to get a precise overview of the risk.
ETFs are "looked through" into their constituents, merged with your single stocks, crypto and ETCs, and visualized
in a Streamlit dashboard.

## Quickstart

```bash
uv sync                                        # install (creates .venv and the `depot-risk` command)
cp data/depot.example.csv data/depot.csv       # then edit with your holdings
uv run depot-risk check                        # offline: what will be processed, what is missing
uv run depot-risk run                          # download -> process -> open dashboard
```

## The flow

| Step | Command | Reads | Writes |
|------|---------|-------|--------|
| 0. Check | `depot-risk check` | `data/depot.csv`, `downloads/` | – (prints status and the next step) |
| 1. Download | `depot-risk download` | `ticker_config.py` | `downloads/*.csv` (ETF compositions) |
| 2. Process | `depot-risk process` | depot, downloads, Yahoo Finance | `data/depot_merged.csv`, `data/isin_information.csv` |
| 3. Dashboard | `depot-risk dashboard` | `data/depot_merged.csv` | – |

`depot-risk run` does 1–3 in one go (`--skip-download` to reuse existing files, `--no-dashboard` to stop after step 2).
Steps 0–3 and `run` accept `--depot`, `--downloads`, `--isin-cache`, `--output` and `-v`; see
`depot-risk <command> --help`.

To find the Yahoo symbol for the `ticker` column, use `depot-risk lookup US67066G1040 "SAP SE"`. It takes ISINs or
names and prints one line each, with name and exchange of the match so that a wrong hit is visible. Yahoo does not
know WKNs, so these are not searched.

`process` remembers Yahoo's answer for every ISIN in `data/isin_information.csv`, including "no result" (empty
`Symbol`). To search such an ISIN again, delete its row or the whole file.

Downloading uses Selenium with Chrome for Amundi, Invesco, HANetf and Xtrackers, so Chrome must be installed.
By default only the ETFs you hold are downloaded (`--all` for every configured ETF). A composition file is replaced
only when its download succeeds; otherwise the previous one is kept. Other files in the folder are not touched.

## The depot file

`data/depot.csv` is semicolon separated, one row per position:

```
wkn;ticker;info;type;01.01.2026;01.07.2026
801498;EQQQ.DE;Invesco EQQQ NASDAQ-100 UCITS ETF;etf;10;12
716460;SAP.DE;SAP SE;aktie;5;5
```

- `ticker` is the Yahoo Finance symbol (used for the live price, converted to EUR). For foreign stocks prefer the symbol
  of the home exchange (`VZ` instead of `BAC.DE` for Verizon), so that they match the holdings of the ETFs.
- `type` is `etf`, `aktie`, `krypto`, `etc`, … Only `etf` rows are looked through; everything else is one position.
- Each `DD.MM.YYYY` column holds the quantity on that date. The latest column with values is evaluated unless you
  pass `--eval-date`. Empty or zero quantity means the position is not held on that date.
  Quantities may be written as `12`, `0.5`, `0,5` or `1.234,5`; any other text is an error.
  So are negative numbers. `1.234` is ambiguous and rejected (write `1234` or `1,234`), unless the file
  shows that the dot is its decimal separator: another quantity like `12.34` or `0.5`, and no comma in any quantity.
- Optional `Sektor` / `Standort` columns override what Yahoo reports. German and English names both work; they are
  mapped to one name by `depot_risk_assessment/mappings.toml`.

## Adding an ETF

Held ETFs need an entry in `depot_risk_assessment/ticker_config.py` (WKN → provider, download URL, file name) to be
looked through. Without one, `process` keeps the ETF as a single position (shown as "ETF (nicht aufgelöst)" in the
dashboard) and logs a warning; `--strict` turns that into an error. `depot-risk check` lists which ETFs are affected.

Supported providers: `iShares`, `amundi`, `invesco`, `hanetf`, `xtrackers`. See `CLAUDE.md` for adding a new one.

## Development

```bash
uv run pytest            # offline; warnings raised by this package fail the run
uv run pytest -m live    # the few tests that need the network
uv run ruff check . && uv run ruff format .
```

## License

Apache License 2.0, see `LICENCE`.
