"""Single entry point for the whole flow: `depot-risk check | download | process | dashboard | run | lookup`."""

import argparse
import logging
import os
import pathlib
import re
import subprocess
import sys

from depot_risk_assessment import settings
from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.ticker_config import EtfSource, ticker_config

logger = logging.getLogger(__name__)

# Six letters or digits with at least one digit
_WKN = re.compile(r"(?=.*\d)[A-Z0-9]{6}", re.IGNORECASE)


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        force=True,
    )


def _etfs_to_download(args: argparse.Namespace) -> dict[str, EtfSource]:
    """By default only download ETFs held in the depot; fall back to all configured ETFs without a depot."""
    from depot_risk_assessment.depot import held_positions, read_depot, resolve_eval_date, split_etfs

    if args.all or not args.depot.exists():
        return ticker_config
    depot = read_depot(args.depot)
    depot = held_positions(depot, resolve_eval_date(depot, getattr(args, "eval_date", None)))
    configured, _ = split_etfs(depot, ticker_config)
    return configured


def cmd_check(args: argparse.Namespace) -> int:
    """Offline overview of what the pipeline will do with the current depot and downloads."""
    from depot_risk_assessment.depot import date_columns, held_positions, read_depot, resolve_eval_date, split_etfs
    from depot_risk_assessment.etf_handling import composition_path

    depot = read_depot(args.depot)
    eval_date = resolve_eval_date(depot, args.eval_date)
    held = held_positions(depot, eval_date)
    print(f"Depot:       {args.depot}")
    print(f"Dates:       {', '.join(date_columns(depot))}  -> evaluating {eval_date}")
    counts = held["type"].value_counts()
    print(f"Positions:   {len(held)} held ({', '.join(f'{n} {t}' for t, n in counts.items())})")

    configured, unconfigured = split_etfs(held, ticker_config)
    print("\nETFs:")
    missing_files = []
    for _, row in held[held["type"] == "etf"].iterrows():
        wkn = row["wkn"]
        if wkn in unconfigured:
            status = "no entry in ticker_config.py -> kept as single position (no look-through)"
        else:
            path = composition_path(wkn, configured[wkn], args.downloads)
            state = "ready" if path.exists() else "missing"
            if state == "missing":
                missing_files.append(wkn)
            status = f"{configured[wkn].provider:<10} composition file {path.name} {state}"
        print(f"  {wkn:<8} {row['ticker']:<10} {status}")

    not_held = sorted(set(ticker_config) - set(held["wkn"]))
    if not_held:
        print(f"\nConfigured but not held on {eval_date} (skipped): {', '.join(not_held)}")

    print("\nNext step: ", end="")
    if missing_files:
        print("depot-risk download   (or `depot-risk run` for everything)")
    elif not args.output.exists():
        print("depot-risk process")
    else:
        print("depot-risk dashboard  (or `depot-risk process` to refresh prices)")
    return 0


def cmd_download(args: argparse.Namespace) -> int:
    from depot_risk_assessment.download_main import download_compositions

    download_compositions(_etfs_to_download(args), args.downloads)
    return 0


def cmd_process(args: argparse.Namespace) -> int:
    from depot_risk_assessment.main import run_pipeline

    run_pipeline(
        ticker_config,
        depot_path=args.depot,
        isin_cache_path=args.isin_cache,
        downloads_dir=args.downloads,
        output_path=args.output,
        eval_date=args.eval_date,
        strict=args.strict,
    )
    return 0


def cmd_dashboard(args: argparse.Namespace) -> int:
    if not args.output.is_file():
        logger.error(f"There is no file {args.output}. Run `depot-risk process` first.")
        return 1
    dashboard = pathlib.Path(__file__).parent / "dashboard.py"
    env = {**os.environ, "DEPOT_MERGED_PATH": str(args.output)}
    # Without an address, Streamlit shows the depot to the whole network.
    options = ["--server.address", "localhost", "--browser.gatherUsageStats", "false"]
    try:
        return subprocess.call([sys.executable, "-m", "streamlit", "run", str(dashboard), *options], env=env)
    except KeyboardInterrupt:  # Ctrl+C is the normal way to close the dashboard; Streamlit has received it, too
        return 0


def cmd_run(args: argparse.Namespace) -> int:
    if not args.skip_download:
        cmd_download(args)
    cmd_process(args)
    if args.no_dashboard:
        return 0
    return cmd_dashboard(args)


def cmd_lookup(args: argparse.Namespace) -> int:
    from depot_risk_assessment.finance_data import search_quote

    exit_code = 0
    for query in args.queries:
        # Yahoo does not index WKNs, and a search for one can return an unrelated stock
        is_wkn = _WKN.fullmatch(query)
        quote = None if is_wkn else search_quote(query)
        if quote is None:
            exit_code = 1
            hint = " (Yahoo does not know WKNs, use the ISIN or the name)" if is_wkn else ""
            print(f"{query}: not found{hint}")
            continue
        details = [quote.get("shortname") or quote.get("longname"), quote.get("exchDisp") or quote.get("exchange")]
        details = ", ".join(d for d in details if d)
        print(f"{query}: {quote['symbol']}" + (f" ({details})" if details else ""))
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    verbose = argparse.ArgumentParser(add_help=False)
    verbose.add_argument("-v", "--verbose", action="store_true", help="debug logging")

    paths = argparse.ArgumentParser(add_help=False, parents=[verbose])
    paths.add_argument("--depot", type=pathlib.Path, default=settings.DEPOT_PATH, help="holdings CSV (%(default)s)")
    paths.add_argument(
        "--isin-cache", type=pathlib.Path, default=settings.ISIN_CACHE_PATH, help="Yahoo lookup cache (%(default)s)"
    )
    paths.add_argument(
        "--downloads", type=pathlib.Path, default=settings.DOWNLOADS_DIR, help="ETF composition files (%(default)s)"
    )
    paths.add_argument("--output", type=pathlib.Path, default=settings.OUTPUT_PATH, help="merged CSV (%(default)s)")

    eval_date = argparse.ArgumentParser(add_help=False)
    eval_date.add_argument(
        "--eval-date", default=None, help="quantity column to evaluate, DD.MM.YYYY (default: latest with values)"
    )

    process = argparse.ArgumentParser(add_help=False)
    process.add_argument("--strict", action="store_true", help="fail if a held ETF has no entry in ticker_config.py")

    download = argparse.ArgumentParser(add_help=False)
    download.add_argument("--all", action="store_true", help="download every configured ETF, not only held ones")

    parser = argparse.ArgumentParser(
        prog="depot-risk",
        description="Look through the ETFs in your depot and show the consolidated risk. "
        "Typical flow: check -> download -> process -> dashboard, or simply `run`.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check", parents=[paths, eval_date], help="show what will be processed (offline)").set_defaults(
        func=cmd_check
    )
    sub.add_parser(
        "download", parents=[paths, eval_date, download], help="1. download ETF composition files"
    ).set_defaults(func=cmd_download)
    sub.add_parser(
        "process", parents=[paths, eval_date, process], help="2. fetch prices and build the merged depot CSV"
    ).set_defaults(func=cmd_process)
    sub.add_parser("dashboard", parents=[paths], help="3. open the Streamlit dashboard").set_defaults(
        func=cmd_dashboard
    )
    run = sub.add_parser("run", parents=[paths, eval_date, process, download], help="download + process + dashboard")
    run.add_argument("--skip-download", action="store_true", help="reuse the files already in the downloads folder")
    run.add_argument("--no-dashboard", action="store_true", help="stop after writing the merged CSV")
    run.set_defaults(func=cmd_run)
    lookup = sub.add_parser("lookup", parents=[verbose], help="find the Yahoo symbol of an ISIN or name")
    lookup.add_argument("queries", nargs="+", metavar="QUERY", help="ISIN or name")
    lookup.set_defaults(func=cmd_lookup)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    _setup_logging(args.verbose)
    try:
        sys.exit(args.func(args))
    except KeyboardInterrupt:
        logger.error("Interrupted")
        sys.exit(130)
    except (DepotRiskError, OSError) as e:
        # Expected, user-fixable problems (missing or unwritable files, validation or download errors): no traceback.
        logger.debug("Details", exc_info=True)
        # The system's own errors have a reason and a path, e.g. "Permission denied: data/depot_merged.csv"
        has_path = isinstance(e, OSError) and e.strerror and e.filename
        logger.error(f"{e.strerror}: {e.filename}" if has_path else str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()
