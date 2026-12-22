"""Stage 1: download the ETF composition files listed in ticker_config into the downloads folder."""

import logging
import os
import pathlib
import tempfile
from collections.abc import Callable

import requests

from depot_risk_assessment.download_amundi import download_amundi_report
from depot_risk_assessment.download_hanetf import download_hanetf_report
from depot_risk_assessment.download_invesco import download_invesco_report
from depot_risk_assessment.errors import DepotRiskError
from depot_risk_assessment.etf_handling import TickerConfig
from depot_risk_assessment.providers import get_provider
from depot_risk_assessment.xslx_helper import read_xlsx_file_without_styles

logger = logging.getLogger(__name__)


def download_url_as_csv(config: TickerConfig, directory: str = "downloads") -> bool:
    response = requests.get(config.url, timeout=60)

    # Check if the request was successful
    if response.status_code == 200:
        file_path = pathlib.Path(directory) / f"{config.file_name}.csv"
        with open(file_path, "wb") as file:
            file.write(response.content)
        logger.info("CSV file downloaded successfully.")
    else:
        logger.error(f"Failed to download CSV file. Status code: {response.status_code}")
        return False
    return True


def download_wrapper(download_func: Callable[[str, str], bool]) -> Callable[[TickerConfig, str], bool]:
    def download_and_convert_xlsx(config: TickerConfig, directory: str = "downloads") -> bool:
        """Generic function to download ETF report, read xlsx, and save as CSV."""
        success = download_func(config.url, directory)
        if not success:
            return False

        # Find the downloaded xlsx file in download_directory
        download_dir = pathlib.Path(directory)
        xlsx_files = sorted(
            download_dir.glob(f"{config.file_name}*.xlsx"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        logger.info(f"Found xlsx files: {[f.name for f in xlsx_files]}")

        if not xlsx_files:
            logger.warning(f"No xlsx file found in {directory}")
            return False

        xlsx_file = xlsx_files[0]
        df = read_xlsx_file_without_styles(str(xlsx_file))
        target = pathlib.Path(directory) / f"{config.file_name}.csv"
        df.to_csv(target, index=False, header=False)
        logger.info(f"Converted {xlsx_file.name} to {target}")
        return True

    return download_and_convert_xlsx


editor_download_functions: dict[str, Callable[[TickerConfig, str], bool]] = {
    "amundi": download_wrapper(download_amundi_report),
    "invesco": download_wrapper(download_invesco_report),
    "iShares": download_url_as_csv,
    "hanetf": download_wrapper(download_hanetf_report),
    "xtrackers": download_wrapper(download_hanetf_report),
}


class DownloadError(DepotRiskError):
    pass


def _download_one(config: TickerConfig, directory: pathlib.Path) -> bool:
    """Download into a temporary folder and move the CSV over the previous one only after success."""
    with tempfile.TemporaryDirectory(prefix=".download-", dir=directory) as staging:
        if not editor_download_functions[config.editor](config, staging):
            return False
        downloaded = config.file_path(pathlib.Path(staging))
        try:
            get_provider(config.editor).read(downloaded)  # e.g. an HTML page served with status 200
        except Exception as e:
            logger.error(f"Download for {config.wkn} is not a valid composition file: {e}")
            return False
        os.replace(downloaded, config.file_path(directory))
    return True


def download_compositions(ticker_config: dict[str, dict[str, str]], directory: pathlib.Path) -> None:
    """Download every ETF in ticker_config into directory; raise DownloadError listing failures.

    A file is only replaced by a successful download, and no other file in directory is touched.
    """
    configs = [TickerConfig(wkn=wkn, **config_data) for wkn, config_data in ticker_config.items()]
    if directory.exists() and not directory.is_dir():
        raise DepotRiskError(f"Downloads path {directory} is not a directory")
    directory.mkdir(parents=True, exist_ok=True)

    failed = []
    for config in configs:
        logger.info(f"Downloading {config.wkn} ({config.editor})")
        try:
            ok = _download_one(config, directory)
        except Exception:
            logger.exception(f"Download for {config.wkn} raised")
            ok = False
        if not ok:
            failed.append(config.wkn)

    if failed:
        raise DownloadError(f"Download failed for {failed} ({len(configs) - len(failed)}/{len(configs)} succeeded)")
    logger.info(f"All {len(configs)} downloads completed successfully into {directory}")


if __name__ == "__main__":
    import sys

    from depot_risk_assessment.cli import main

    main(["download", *sys.argv[1:]])
