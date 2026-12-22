"""Stage 1: download the ETF composition files listed in ticker_config into the downloads folder."""

import logging
import os
import pathlib
import tempfile

from depot_risk_assessment.errors import DepotRiskError, DownloadError
from depot_risk_assessment.etf_handling import composition_path
from depot_risk_assessment.providers import get_provider
from depot_risk_assessment.ticker_config import EtfSource

logger = logging.getLogger(__name__)


def _download_one(source: EtfSource, target: pathlib.Path) -> None:
    """Download into a temporary folder and replace the previous file only by one that can be read."""
    provider = get_provider(source.provider)
    with tempfile.TemporaryDirectory(prefix=".download-", dir=target.parent) as staging:
        downloaded = pathlib.Path(staging) / target.name
        provider.download(source.source_id, downloaded)
        provider.read(downloaded)  # raises e.g. for an HTML page served with status 200
        os.replace(downloaded, target)


def _has_file(wkn: str, source: EtfSource, directory: pathlib.Path) -> bool:
    try:
        return composition_path(wkn, source, directory).exists()
    except DepotRiskError:  # unknown provider
        return False


def download_compositions(ticker_config: dict[str, EtfSource], directory: pathlib.Path) -> None:
    """Download every ETF in ticker_config into directory; raise DownloadError listing failures.

    A file is only replaced by a successful download, and no other file in directory is touched.
    """
    if directory.exists() and not directory.is_dir():
        raise DepotRiskError(f"Downloads path {directory} is not a directory")
    directory.mkdir(parents=True, exist_ok=True)

    failed = []
    for wkn, source in ticker_config.items():
        etf = f"{wkn} ({source.provider}, {source.source_id})"
        logger.info(f"Downloading {etf}")
        try:
            _download_one(source, composition_path(wkn, source, directory))
        except DepotRiskError as e:
            logger.debug("Details", exc_info=True)
            logger.error(f"Download for {etf} failed: {e}")
            failed.append(wkn)
        except Exception:
            logger.exception(f"Download for {etf} failed")
            failed.append(wkn)

    count = len(ticker_config)
    if failed:
        summary = f"Download failed for {failed} ({count - len(failed)}/{count} succeeded)."
        without_file = [wkn for wkn in failed if not _has_file(wkn, ticker_config[wkn], directory)]
        if not without_file:
            raise DownloadError(
                f"{summary} Their previous files are kept; `depot-risk run --skip-download` continues with them."
            )
        raise DownloadError(
            f"{summary} There is no previous file for {without_file}. If you hold the ETF, save the file by hand "
            "(`depot-risk check` shows its name; for Invesco, the ERROR line above has the steps), or remove the entry "
            "from ticker_config.py to keep the ETF as a single position. Then continue with "
            "`depot-risk run --skip-download`."
        )
    logger.info(f"All {count} downloads completed successfully into {directory}")


if __name__ == "__main__":
    import sys

    from depot_risk_assessment.cli import main

    main(["download", *sys.argv[1:]])
