"""Tests for the Invesco download with a fake browser. The real page cannot be tested without Chrome."""

import os
import pathlib

import pytest
from selenium.common.exceptions import NoSuchElementException, WebDriverException
from urllib3.exceptions import MaxRetryError

from depot_risk_assessment.download_main import download_compositions
from depot_risk_assessment.errors import DownloadError
from depot_risk_assessment.providers import get_provider, invesco
from depot_risk_assessment.ticker_config import EtfSource

URL = "https://www.invesco.com/fund.html#Positionen"


class FakeElement:
    def __init__(self, xpath: str, clicked: list[str]) -> None:
        self.xpath, self.clicked = xpath, clicked

    def is_displayed(self) -> bool:
        return True

    def is_enabled(self) -> bool:
        return True

    def click(self) -> None:
        self.clicked.append(self.xpath)


class FakeChrome:
    """Knows the buttons in `buttons` and writes `files` into its download folder when the export is clicked."""

    buttons = ("Alle cookies ablehnen", "country-splash", "Privatanleger", "Bestätigen", "Daten exportieren")
    files: tuple[str, ...] = ("holdings.xlsx",)
    last: "FakeChrome"

    def __init__(self, options) -> None:
        self.folder = pathlib.Path(options.experimental_options["prefs"]["download.default_directory"])
        self.clicked: list[str] = []
        self.closed = False
        type(self).last = self

    def get(self, url: str) -> None:
        self.url = url

    def find_element(self, by: str, xpath: str) -> FakeElement:
        # the investor dialog closes when it is confirmed
        closed = "country-splash" in xpath and any("Bestätigen" in x for x in self.clicked)
        if closed or not any(button in xpath for button in self.buttons):
            raise NoSuchElementException
        return FakeElement(xpath, self.clicked)

    def execute_script(self, script: str, element: FakeElement) -> None:
        if ".click()" in script:
            element.click()
            for file in self.files:
                (self.folder / file).write_text("data")

    def quit(self) -> None:
        self.closed = True


@pytest.fixture
def chrome(monkeypatch) -> type[FakeChrome]:
    class Chrome(FakeChrome):
        pass

    monkeypatch.setattr("selenium.webdriver.Chrome", Chrome)
    monkeypatch.setattr("time.sleep", lambda seconds: None)  # between two looks at the page or folder
    monkeypatch.setattr(invesco, "_PAGE_TIMEOUT", 0.01)
    monkeypatch.setattr(invesco, "_FILE_TIMEOUT", 0.01)
    return Chrome


def _download(tmp_path: pathlib.Path) -> pathlib.Path:
    target = tmp_path / "801498.xlsx"
    get_provider("invesco").download(URL, target)
    return target


@pytest.mark.parametrize("dialogs", [True, False])
def test_the_exported_file_becomes_the_target(tmp_path, chrome, dialogs):
    if not dialogs:
        chrome.buttons = ("Daten exportieren",)
    target = _download(tmp_path)
    assert target.read_text() == "data"
    assert list(tmp_path.iterdir()) == [target]
    assert chrome.last.url == URL
    assert len(chrome.last.clicked) == (4 if dialogs else 1)
    assert chrome.last.closed


@pytest.mark.parametrize("files", [(), ("holdings.xlsx", "Unconfirmed 1.crdownload"), ("holdings.html",)])
def test_without_a_finished_file_it_fails_and_explains_the_manual_download(tmp_path, chrome, files):
    chrome.files = files
    with pytest.raises(DownloadError) as error:
        _download(tmp_path)
    assert "Daten exportieren" in str(error.value) and "801498.xlsx" in str(error.value)
    assert "\n" not in str(error.value)
    assert list(tmp_path.iterdir()) == []
    assert chrome.last.closed


@pytest.mark.parametrize(("setting", "expected"), [(None, "true"), ("false", "false")])
def test_selenium_sends_no_usage_statistics_unless_the_user_wants_it(tmp_path, chrome, monkeypatch, setting, expected):
    monkeypatch.setenv("SE_AVOID_STATS", setting or "")
    if setting is None:
        monkeypatch.delenv("SE_AVOID_STATS")
    seen = []
    monkeypatch.setattr(chrome, "get", lambda self, url: seen.append(os.environ.get("SE_AVOID_STATS")))
    _download(tmp_path)
    assert seen == [expected]


def test_a_missing_export_button_fails_without_waiting_for_input(tmp_path, chrome):
    chrome.buttons = ()
    with pytest.raises(DownloadError, match="Daten exportieren"):
        _download(tmp_path)
    assert chrome.last.closed


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (WebDriverException("cannot find Chrome binary\nStacktrace: ..."), "cannot find Chrome binary"),
        (MaxRetryError(None, "/session", "chromedriver is gone"), "chromedriver is gone"),
        (ConnectionResetError(), "ConnectionResetError"),
    ],
)
def test_any_failure_of_chrome_explains_the_manual_download(tmp_path, monkeypatch, caplog, error, reason):
    def fail(options):
        raise error

    monkeypatch.setattr("selenium.webdriver.Chrome", fail)
    with pytest.raises(DownloadError):
        download_compositions({"801498": EtfSource("invesco", URL)}, tmp_path)
    (message,) = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert reason in message and URL in message and "801498.xlsx" in message
    assert "\n" not in message and "Traceback" not in caplog.text


def test_a_browser_that_dies_during_the_export_explains_the_manual_download(tmp_path, chrome, monkeypatch):
    def fail(self, by, xpath):
        raise MaxRetryError(None, "/element", "chromedriver is gone")

    monkeypatch.setattr(chrome, "find_element", fail)
    with pytest.raises(DownloadError, match=r"chromedriver is gone.*801498\.xlsx"):
        _download(tmp_path)
    assert chrome.last.closed
