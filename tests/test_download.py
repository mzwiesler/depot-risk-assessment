"""Tests for download_compositions: with a fake provider, and with every HTTP provider on a faked network."""

import json
import pathlib
import subprocess
import sys

import pandas as pd
import pytest
import requests

from depot_risk_assessment import providers
from depot_risk_assessment.cli import main as cli_main
from depot_risk_assessment.download_main import download_compositions
from depot_risk_assessment.errors import DepotRiskError, DownloadError
from depot_risk_assessment.providers import get_provider
from depot_risk_assessment.ticker_config import EtfSource, ticker_config
from tests.compositions import write_amundi, write_hanetf, write_ishares, write_xtrackers

APPLE = "US0378331005"
HTML = b"<!DOCTYPE html>\n<html>\n<head></head>\n<body>\n</body>\n</html>\n"
GOOD = EtfSource("fake", "ok")


class FakeProvider:
    """Its source_id says what happens. A file is valid if it starts with "new"."""

    name = "fake"
    suffix = ".txt"

    @staticmethod
    def download(source_id: str, target: pathlib.Path) -> None:
        if source_id == "nothing":
            return
        target.write_text("<html>" if source_id == "page" else f"new {target.stem}")
        target.with_name("unfinished.tmp").write_text("x")
        if source_id == "refused":
            raise DownloadError("HTTP 500")
        if source_id == "bug":
            raise RuntimeError("boom")

    @staticmethod
    def read(path: pathlib.Path) -> pd.DataFrame:
        if not path.read_text().startswith("new"):
            raise DepotRiskError(f"{path.name} is not valid")
        return pd.DataFrame({"Gewichtung": [1.0]})


@pytest.fixture
def downloads(tmp_path: pathlib.Path, monkeypatch) -> pathlib.Path:
    monkeypatch.setitem(providers._PROVIDERS, "fake", FakeProvider)
    directory = tmp_path / "downloads"
    directory.mkdir()
    (directory / "GOOD01.txt").write_text("old good")
    (directory / "BAD001.txt").write_text("old bad")
    (directory / "unrelated.txt").write_text("keep me")
    return directory


def _contents(directory: pathlib.Path) -> dict[str, str]:
    return {p.name: p.read_text() for p in directory.iterdir()}


@pytest.mark.parametrize(
    ("failure", "reason"),
    [("refused", "HTTP 500"), ("bug", "boom"), ("page", "not valid"), ("nothing", "BAD001"), ("typo", "typo")],
)
def test_failed_download_keeps_previous_and_unrelated_files(downloads, caplog, failure, reason):
    bad = EtfSource("typo", "ok") if failure == "typo" else EtfSource("fake", failure)
    with pytest.raises(DownloadError, match=r"\['BAD001'\] \(1/2 succeeded\)"):
        download_compositions({"BAD001": bad, "GOOD01": GOOD}, downloads)
    assert _contents(downloads) == {
        "GOOD01.txt": "new GOOD01",
        "BAD001.txt": "old bad",
        "unrelated.txt": "keep me",
    }
    assert "BAD001" in caplog.text and reason in caplog.text
    assert ("Traceback" in caplog.text) == (failure in ["bug", "nothing"])


@pytest.mark.parametrize("command", ["run", "download"])
@pytest.mark.parametrize("without_file", [[], ["NEW001"], ["TYPO01"]], ids=["older files", "no file", "typo"])
def test_the_error_only_promises_to_continue_if_every_failed_etf_has_a_file(
    downloads, monkeypatch, capsys, command, without_file
):
    """BAD001 has an older file."""
    refused = EtfSource("fake", "refused")
    config = {"GOOD01": GOOD, "BAD001": refused, "NEW001": refused, "TYPO01": EtfSource("typo", "ok")}
    config = {wkn: source for wkn, source in config.items() if wkn in ["GOOD01", "BAD001", *without_file]}
    monkeypatch.setattr("depot_risk_assessment.cli.ticker_config", config)
    with pytest.raises(SystemExit) as exit_info:
        cli_main([command, "--depot", str(downloads / "none.csv"), "--downloads", str(downloads)])
    assert exit_info.value.code == 1
    message = capsys.readouterr().err.splitlines()[-1]
    assert f"Download failed for {['BAD001', *without_file]}" in message
    assert "`depot-risk run --skip-download`" in message
    if without_file:
        assert f"no previous file for {without_file}" in message
        assert "by hand" in message and "remove" in message and "ticker_config.py" in message
    else:
        assert message.endswith("Their previous files are kept; `depot-risk run --skip-download` continues with them.")


def test_creates_missing_directory(downloads):
    directory = downloads / "nested" / "folder"
    download_compositions({"GOOD01": GOOD}, directory)
    assert _contents(directory) == {"GOOD01.txt": "new GOOD01"}


class FakeNetwork:
    """Answers every request with one response and keeps the requests."""

    def __init__(self) -> None:
        self.status, self.content = 200, b""
        self.error: Exception | None = None
        self.requests: list[requests.PreparedRequest] = []
        self.timeouts: list = []

    def send(self, adapter: object, request: requests.PreparedRequest, timeout=None, **kwargs) -> requests.Response:
        self.requests.append(request)
        self.timeouts.append(timeout)
        if self.error:
            raise self.error
        response = requests.Response()
        response.status_code, response._content, response.url = self.status, self.content, request.url
        response.reason = {200: "OK", 400: "Bad Request", 503: "Service Unavailable"}[self.status]
        response.request = request
        return response


@pytest.fixture
def network(monkeypatch) -> FakeNetwork:
    network = FakeNetwork()
    monkeypatch.setattr("requests.adapters.HTTPAdapter.send", lambda *args, **kwargs: network.send(*args, **kwargs))
    return network


# provider: its source_id, a writer for a valid file with one holding, and a part of the URL that must be requested
HTTP_PROVIDERS = {
    "iShares": ("290846", lambda p: write_ishares(p, ("AAPL", "APPLE", "IT", "Aktien", "5", "Irland")), "=290846"),
    "amundi": (
        "LU1861137484",
        lambda p: write_amundi(p, ("EQUITY_ORDINARY", "AAPL UW", APPLE, "APPLE", 1.0, "USD", "Energy", "Ireland")),
        "/getProductsData",
    ),
    "xtrackers": (
        "IE00BZ02LR44",
        lambda p: write_xtrackers(p, ("APPLE", APPLE, "Irland", "Aktien", "Finanzen", 1.0)),
        "/constituent/IE00BZ02LR44/",
    ),
    "hanetf": ("INQQ-holdings", lambda p: write_hanetf(p, ("APPLE", "Ireland", APPLE, 1.0)), ".com/INQQ-holdings"),
}


@pytest.mark.parametrize("provider", HTTP_PROVIDERS)
def test_a_file_is_requested_and_stored_unchanged(tmp_path, network, provider):
    source_id, write, url = HTTP_PROVIDERS[provider]
    write(tmp_path / "answer")
    network.content = (tmp_path / "answer").read_bytes()
    target = tmp_path / f"ABC123{get_provider(provider).suffix}"
    download_compositions({"ABC123": EtfSource(provider, source_id)}, tmp_path)
    assert target.read_bytes() == network.content
    assert get_provider(provider).read(target)["Name"].tolist() == ["APPLE"]
    (request,) = network.requests
    assert url in request.url and request.url.startswith("https://")
    assert network.timeouts[0] is not None


def test_amundi_is_asked_for_one_product_with_the_fields_that_read_needs(tmp_path, network):
    get_provider("amundi").download("LU1861137484", tmp_path / "file")
    (request,) = network.requests
    body = json.loads(request.body)
    assert request.method == "POST"
    assert body["productIds"] == ["LU1861137484"]
    assert {"type", "bbg", "isin", "name", "weight", "currency", "sector", "countryOfRisk"} <= set(
        body["composition"]["compositionFields"]
    )


@pytest.mark.parametrize("provider", HTTP_PROVIDERS)
def test_an_html_page_with_status_200_does_not_replace_the_last_good_file(tmp_path, network, caplog, provider):
    previous = tmp_path / f"ABC123{get_provider(provider).suffix}"
    previous.write_text("old good")
    network.content = HTML
    with pytest.raises(DownloadError, match="ABC123"):
        download_compositions({"ABC123": EtfSource(provider, "1")}, tmp_path)
    assert _contents(tmp_path) == {previous.name: "old good"}
    assert "not a valid composition file" in caplog.text
    assert "Traceback" not in caplog.text


@pytest.mark.parametrize("provider", HTTP_PROVIDERS)
def test_an_http_error_is_a_download_error_with_the_status(tmp_path, network, provider):
    network.status, network.content = 503, HTML
    with pytest.raises(DownloadError, match="503 Service Unavailable"):
        get_provider(provider).download("1", tmp_path / "file")
    assert not (tmp_path / "file").exists()


def test_the_log_names_the_provider_and_the_source_id_that_failed(tmp_path, network, caplog):
    """This is how iShares answers a wrong portfolio id."""
    network.status = 400
    with pytest.raises(DownloadError):
        download_compositions({"ABC123": EtfSource("iShares", "29084")}, tmp_path)
    (message,) = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert message == "Download for ABC123 (iShares, 29084) failed: the site answered 400 Bad Request"


@pytest.mark.parametrize("error", [requests.ConnectionError("no route"), requests.ReadTimeout("no answer")])
def test_a_network_failure_is_a_download_error(tmp_path, network, error):
    network.error = error
    with pytest.raises(DownloadError, match=str(error)):
        get_provider("iShares").download("1", tmp_path / "file")


def test_selenium_is_only_needed_to_download_from_invesco():
    code = (
        "import sys, depot_risk_assessment.main, depot_risk_assessment.download_main; print('selenium' in sys.modules)"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert result.stdout == "False\n"


def test_every_configured_etf_has_a_known_provider():
    assert {source.provider for source in ticker_config.values()} <= set(providers._PROVIDERS)


@pytest.mark.live
@pytest.mark.parametrize("provider", HTTP_PROVIDERS)
def test_live_download(tmp_path, provider):
    wkn, source = next(item for item in ticker_config.items() if item[1].provider == provider)
    download_compositions({wkn: source}, tmp_path)
    (path,) = tmp_path.iterdir()
    composition = get_provider(provider).read(path)
    assert len(composition) > 10
    assert composition["ISIN" if "ISIN" in composition else "Emittententicker"].notna().sum() > 10
