"""Tests for download_compositions with the provider downloaders replaced by local fakes."""

import pathlib
from types import SimpleNamespace

import pytest

from depot_risk_assessment import download_main
from depot_risk_assessment.download_main import DownloadError, download_compositions
from depot_risk_assessment.etf_handling import TickerConfig

CONFIG = {
    "GOOD01": {"editor": "fake", "url": "ok", "file_name": "good_fund"},
    "BAD001": {"editor": "fake", "url": "fail", "file_name": "bad_fund"},
}


def _fake_download(config: TickerConfig, directory: str) -> bool:
    """Write a (possibly partial) CSV plus a raw file, then succeed or fail depending on the config's url."""
    target = pathlib.Path(directory)
    (target / f"{config.file_name}.csv").write_text(f"new {config.wkn}")
    (target / f"{config.file_name}.xlsx").write_text("raw")
    if config.url == "raise":
        raise RuntimeError("boom")
    return config.url == "ok"


@pytest.fixture(autouse=True)
def fake_provider(monkeypatch):
    monkeypatch.setitem(download_main.editor_download_functions, "fake", _fake_download)
    monkeypatch.setattr(download_main, "get_provider", lambda editor: SimpleNamespace(read=pathlib.Path.read_text))


@pytest.fixture
def downloads(tmp_path: pathlib.Path) -> pathlib.Path:
    directory = tmp_path / "downloads"
    directory.mkdir()
    (directory / "good_fund.csv").write_text("old good")
    (directory / "bad_fund.csv").write_text("old bad")
    (directory / "unrelated.txt").write_text("keep me")
    return directory


def _contents(directory: pathlib.Path) -> dict[str, str]:
    return {p.name: p.read_text() for p in directory.iterdir()}


@pytest.mark.parametrize("failure", ["fail", "raise"])
def test_failed_download_keeps_previous_and_unrelated_files(downloads, failure):
    config = {**CONFIG, "BAD001": {**CONFIG["BAD001"], "url": failure}}
    with pytest.raises(DownloadError, match="BAD001"):
        download_compositions(config, downloads)
    assert _contents(downloads) == {
        "good_fund.csv": "new GOOD01",
        "bad_fund.csv": "old bad",
        "unrelated.txt": "keep me",
    }


def test_creates_missing_directory(tmp_path):
    directory = tmp_path / "nested" / "downloads"
    download_compositions({"GOOD01": CONFIG["GOOD01"]}, directory)
    assert _contents(directory) == {"good_fund.csv": "new GOOD01"}


def test_success_without_a_csv_is_a_failure(downloads, monkeypatch):
    monkeypatch.setitem(download_main.editor_download_functions, "fake", lambda config, directory: True)
    with pytest.raises(DownloadError, match="GOOD01"):
        download_compositions({"GOOD01": CONFIG["GOOD01"]}, downloads)
    assert (downloads / "good_fund.csv").read_text() == "old good"
