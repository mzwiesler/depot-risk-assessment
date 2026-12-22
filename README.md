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

`depot-risk` without `uv run` in front, as in the rest of this page, only works in an activated `.venv`
(`source .venv/bin/activate`).

## The flow

| Step | Command | Reads | Writes |
|------|---------|-------|--------|
| 0. Check | `depot-risk check` | `data/depot.csv`, `downloads/` | – (prints status and the next step) |
| 1. Download | `depot-risk download` | `data/depot.csv`, `ticker_config.py` | `downloads/<WKN>.*` (ETF compositions) |
| 2. Process | `depot-risk process` | depot, downloads, Yahoo Finance | `data/depot_merged.csv`, `data/isin_information.csv` |
| 3. Dashboard | `depot-risk dashboard` | `data/depot_merged.csv` | – |

The dashboard shows ranked bar charts (top positions, Type, Sektor, Standort) in percent or euro, with sidebar
filters, and a table of all positions that can be downloaded as CSV (`;` separated with a decimal comma, for Excel).
Close it with Ctrl+C in the terminal. It can only be opened on this computer; to show it to other devices in your
network, start it with `uv run streamlit run depot_risk_assessment/dashboard.py` instead.

`depot-risk run` does 1–3 in one go (`--skip-download` to reuse existing files, `--no-dashboard` to stop after step 2).
Steps 0–3 and `run` accept `--depot`, `--downloads`, `--isin-cache`, `--output` and `-v`; see
`depot-risk <command> --help`.

To find the Yahoo symbol for the `ticker` column, use `depot-risk lookup US67066G1040 "SAP SE"`. It takes ISINs or
names and prints one line each, with name and exchange of the match so that a wrong hit is visible. Yahoo does not
know WKNs, so these are not searched.

`process` searches the holdings of the ETFs on Yahoo if their file has an ISIN but no ticker. That can take minutes on
the first run. The answers are kept in `data/isin_information.csv`, also if you stop with Ctrl+C, and including "no
result" (empty `Symbol`). To search such an ISIN again, delete its row or the whole file. If Yahoo refuses the search,
the log ends with a warning that the result is incomplete; run `depot-risk process` later to complete it.

By default only the ETFs you hold are downloaded (`--all` for every configured ETF). A composition file is replaced
only by a complete new one; otherwise the previous one is kept. Other files in the folder are not touched.
Files of earlier versions, with names like `Constituent_IE00BZ02LR44.csv`, are not used any more and can be deleted.

Chrome is needed for Invesco only, because that site does not answer other programs. Selenium, which controls Chrome,
may download a matching browser driver, or Chrome itself if it finds none. If that does not work, open the page of the
fund in your browser, click "Daten exportieren", save the file as `downloads/<WKN>.xlsx` (`801498.xlsx` for the EQQQ)
and continue with `depot-risk run --skip-download`. Or remove the ETF from `ticker_config.py` to keep it as a single
position.

## The depot file

`data/depot.csv` is semicolon separated, one row per position:

```
wkn;ticker;info;type;01.01.2026;01.07.2026
A2DVB9;2B7K.DE;iShares MSCI World SRI UCITS ETF;etf;50;60
716460;SAP.DE;SAP SE;aktie;5;5
```

- `ticker` is the Yahoo Finance symbol (used for the live price, converted to EUR). For foreign stocks prefer the symbol
  of the home exchange (`VZ` instead of `BAC.DE` for Verizon), so that they match the holdings of the ETFs.
- `type` is `etf`, `aktie`, `krypto`, `etc`, … Only `etf` rows are looked through; everything else is one position.
- Each `DD.MM.YYYY` column holds the quantity on that date. The latest column with values is evaluated unless you
  pass `--eval-date`. Empty or zero quantity means the position is not held on that date.
  The value is always this quantity times today's price, also for an older date.
  Quantities may be written as `12`, `0.5`, `0,5` or `1.234,5`; any other text is an error.
  So are negative numbers. `1.234` is ambiguous and rejected (write `1234` or `1,234`), unless the file
  shows that the dot is its decimal separator: another quantity like `12.34` or `0.5`, and no comma in any quantity.
- Optional `Sektor` / `Standort` columns override what Yahoo reports. German and English names both work; they are
  mapped to one name by `depot_risk_assessment/mappings.toml`. If a stock that you also hold through a fund is shown
  twice (as `GARMIN` and `GARMIN LTD`, or with the country after the name), Yahoo and the fund disagree on its sector
  and country: set `Standort` to the country that the fund uses.

## Adding an ETF

Held ETFs need an entry in `depot_risk_assessment/ticker_config.py` to be looked through, with the WKN, the provider and
the `source_id`, which is the provider's own name for the ETF:

```python
"A2DVB9": EtfSource("iShares", "290846"),
```

| Provider | `source_id` | Where to find it |
|----------|-------------|------------------|
| `iShares` | portfolio id | the number in the address of the product page: `ishares.com/de/…/produkte/290846/…` |
| `amundi` | ISIN | product page or your broker |
| `xtrackers` | ISIN | product page or your broker |
| `hanetf` | name of the holdings page | last part of the address of the holdings file: `etp.hanetf.com/INQQ-holdings` |
| `invesco` | address of the product page | copy it from the browser |

Without an entry, `process` keeps the ETF as a single position (shown as "ETF (nicht aufgelöst)" in the dashboard) and
logs a warning; `--strict` turns that into an error. `depot-risk check` lists which ETFs are affected. See `CLAUDE.md`
for adding a new provider.

## Development

```bash
uv run pytest            # offline; warnings raised by this package fail the run
uv run pytest -m live    # the few tests that need the network
uv run ruff check . && uv run ruff format .
```

## License

Apache License 2.0, see `LICENCE`.
