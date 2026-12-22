"""Default file locations. All paths are relative to the working directory (the repo root)."""

from pathlib import Path

DATA_DIR = Path("data")
DEPOT_PATH = DATA_DIR / "depot.csv"
ISIN_CACHE_PATH = DATA_DIR / "isin_information.csv"
OUTPUT_PATH = DATA_DIR / "depot_merged.csv"
DOWNLOADS_DIR = Path("downloads")

DATE_FORMAT = "%d.%m.%Y"

# Type of a held ETF that could not be looked through; written by the pipeline and highlighted by the dashboard.
UNRESOLVED_ETF_TYPE = "ETF (nicht aufgelöst)"
