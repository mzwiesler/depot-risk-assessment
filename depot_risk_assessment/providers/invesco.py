import contextlib
import logging
import os
import pathlib
import tempfile
from typing import TYPE_CHECKING

import pandas as pd

from depot_risk_assessment.errors import DownloadError
from depot_risk_assessment.providers._base import cut_par_value
from depot_risk_assessment.providers._files import read_xlsx

if TYPE_CHECKING:
    from selenium.webdriver import Chrome

logger = logging.getLogger(__name__)

name = "invesco"
suffix = ".xlsx"

_COLUMNS = {"Full name": "Name", "ISIN": "ISIN", "Weight": "Gewichtung"}

# Seconds to wait for a button of the page and for the exported file
_PAGE_TIMEOUT = 10
_FILE_TIMEOUT = 60


def download(source_id: str, target: pathlib.Path) -> None:
    """Export the holdings with Chrome, because the site only answers browsers. source_id: URL of the product page."""
    from selenium import webdriver
    from selenium.common.exceptions import WebDriverException
    from selenium.webdriver.support.ui import WebDriverWait

    with tempfile.TemporaryDirectory(dir=target.parent) as folder:
        options = webdriver.ChromeOptions()
        options.add_argument("--start-maximized")
        options.add_experimental_option(
            "prefs",
            {"download.default_directory": str(pathlib.Path(folder).absolute()), "download.prompt_for_download": False},
        )
        try:
            logger.info("Opening Chrome to export the holdings from the Invesco page")
            driver = webdriver.Chrome(options=options)
            try:
                _export(driver, source_id)
                file = WebDriverWait(driver, _FILE_TIMEOUT).until(
                    lambda _: _finished_file(pathlib.Path(folder)), "the export did not arrive"
                )
            finally:
                driver.quit()
        except WebDriverException as e:
            reason = (e.msg or type(e).__name__).splitlines()[0]
            raise DownloadError(
                f"Export with Chrome failed: {reason}. Open {source_id} in a browser, click 'Daten exportieren' "
                f"and save the file as {target.name} in the downloads folder."
            ) from e
        os.replace(file, target)


def _export(driver: "Chrome", url: str) -> None:
    """Close the dialogs of the page, which are not always shown, and click on the export button."""
    from selenium.common.exceptions import WebDriverException
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support import expected_conditions as EC
    from selenium.webdriver.support.ui import WebDriverWait

    wait = WebDriverWait(driver, _PAGE_TIMEOUT)

    def click(xpath: str) -> None:
        wait.until(EC.element_to_be_clickable((By.XPATH, xpath))).click()

    driver.get(url)
    with contextlib.suppress(WebDriverException):
        click("//button[contains(text(), 'Alle cookies ablehnen')]")
    with contextlib.suppress(WebDriverException):
        investor_dialog = (By.XPATH, "//div[contains(@class, 'country-splash')]")
        wait.until(EC.presence_of_element_located(investor_dialog))
        click("//div[@data-audience='Privatanleger']//button")
        click("//button[contains(., 'Bestätigen')]")
        wait.until(EC.invisibility_of_element_located(investor_dialog))

    export = "//button[contains(., 'Daten exportieren')]"
    button = wait.until(EC.presence_of_element_located((By.XPATH, export)), "no button 'Daten exportieren' on the page")
    driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", button)
    driver.execute_script("arguments[0].click();", button)


def _finished_file(folder: pathlib.Path) -> pathlib.Path | None:
    """The exported file, as soon as Chrome has no unfinished download (.crdownload) next to it any more."""
    files = list(folder.iterdir())
    if any(file.suffix == ".crdownload" for file in files):
        return None
    return next((file for file in files if file.suffix == suffix and file.stat().st_size), None)


def read(path: pathlib.Path) -> pd.DataFrame:
    df = read_xlsx(path, _COLUMNS, name)
    return df.assign(Name=cut_par_value(df["Name"]))
