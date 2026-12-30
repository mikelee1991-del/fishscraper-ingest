#!/usr/bin/env python3
"""All-403 dock-report windows keep the last good Release when it is fresh."""

from __future__ import annotations

import json
import os
import sys
import tempfile
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
import scrape_fish_reports as sfr  # noqa: E402
from scrape_fish_reports import (  # noqa: E402
    WINDOW_ASSET,
    FreshnessUnknown,
    fish_report_session,
    handle_all_403_block,
    last_good_window_updated_at,
)

HTML = """
<html><body>
<input type="date" id="dock-date" name="date" value="__DATE__">
<div class="panel">
  <h2>San Pedro Fish Counts</h2>
  <table><tbody>
    <tr>
      <td><a href="/boats/freedom.php">Freedom</a><br>
          <a href="/landings/22nd.php">22nd Street Landing</a><br>San Pedro</td>
      <td>12 Anglers<br>1/2 Day</td>
      <td>10 Rockfish, 2 Lingcod</td>
    </tr>
  </tbody></table>
</div>
</body></html>
"""

START = "2026-12-28"
END = "2026-12-29"
DAYS = [date(2026, 12, 28), date(2026, 12, 29)]
FIXED_NOW = datetime(2026, 12, 31, 6, 5, 44, tzinfo=timezone.utc)


class FakeResponse:
    def __init__(self, status_code: int, text: str = "", payload: object | None = None):
        self.status_code = status_code
        self.text = text
        self._payload = payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            err = requests.HTTPError(
                f"{self.status_code} Client Error for url: fake",
                response=self,
            )
            raise err

    def json(self) -> object:
        if self._payload is not None:
            return self._payload
        return json.loads(self.text)


class FakeSiteSession:
    """Counts dock-report GETs. Never opens a network socket."""

    def __init__(self, handler):
        self.handler = handler
        self.calls: list[str] = []

    def get(self, url, timeout=60):
        self.calls.append(url)
        return self.handler(url)


class FakeGitHubSession:
    def __init__(self, response=None, error: Exception | None = None):
        self.response = response
        self.error = error
        self.calls: list[str] = []

    def get(self, url, headers=None, timeout=30):
        self.calls.append(url)
        if "socalfishreports.com" in url:
            raise AssertionError(f"live dock-report request is forbidden in tests: {url}")
        if self.error is not None:
            raise self.error
        return self.response

    def close(self) -> None:
        return None


def _http_handler(status_by_date: dict[str, int], html: str = HTML):
    def handler(url: str) -> FakeResponse:
        if "socalfishreports.com" not in url:
            raise AssertionError(f"unexpected URL {url}")
        day = url.rsplit("date=", 1)[-1]
        status = status_by_date[day]
        if status == 200:
            return FakeResponse(200, html.replace("__DATE__", day))
        return FakeResponse(status, "forbidden" if status == 403 else "error")

    return handler


@contextmanager
def _patched_site(handler, github_updated_at=None, github_error=None):
    session = FakeSiteSession(handler)
    patches = [
        patch.object(sfr, "fish_report_session", lambda: session),
        patch.object(sfr.time, "sleep", lambda *_args, **_kwargs: None),
    ]
    if github_error is not None:
        patches.append(
            patch.object(
                sfr,
                "last_good_window_updated_at",
                side_effect=github_error,
            )
        )
    elif github_updated_at is not None:
        patches.append(
            patch.object(
                sfr,
                "last_good_window_updated_at",
                return_value=github_updated_at,
            )
        )
    for item in patches:
        item.start()
    try:
        yield session
    finally:
        for item in reversed(patches):
            item.stop()


def _run_publish(path: Path, extra_env: dict[str, str] | None = None) -> tuple[int, str, str]:
    argv = [
        "scrape_fish_reports.py",
        "--publish-window",
        str(path),
        "--start",
        START,
        "--end",
        END,
        "--days",
        "2",
        "--workers",
        "1",
    ]
    stdout = StringIO()
    stderr = StringIO()
    old_argv = sys.argv
    old_env = {key: os.environ.get(key) for key in ("GITHUB_OUTPUT", "GITHUB_TOKEN", "GH_TOKEN")}
    sys.argv = argv
    if extra_env:
        os.environ.update(extra_env)
    code = 0
    try:
        with redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                sfr.main()
            except SystemExit as exc:
                code = int(exc.code or 0)
    finally:
        sys.argv = old_argv
        for key, value in old_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
    return code, stdout.getvalue(), stderr.getvalue()


def _assert_nothing_written(path: Path) -> None:
    assert not path.exists(), path
    assert not path.with_name("window_summary.json").exists()
    leftovers = [
        item
        for item in path.parent.glob("*")
        if item.name != "github_output"
    ]
    assert leftovers == [], leftovers


def test_session_does_not_retry() -> None:
    session = fish_report_session()
    for adapter in session.adapters.values():
        retries = adapter.max_retries
        total = getattr(retries, "total", retries)
        assert total == 0, retries
        status_forcelist = getattr(retries, "status_forcelist", ())
        assert 403 not in set(status_forcelist or ())


def test_403_requested_only_once() -> None:
    handler = _http_handler({day.isoformat(): 403 for day in DAYS})
    with _patched_site(handler) as session:
        rows, errors, forbidden = sfr.scrape_days(DAYS, workers=1)
    assert rows == []
    assert sorted(errors) == [START, END]
    assert sorted(forbidden) == [START, END]
    assert len(session.calls) == 2, session.calls
    assert session.calls.count(f"{sfr.FISH_REPORT_URL}?date={START}") == 1
    assert session.calls.count(f"{sfr.FISH_REPORT_URL}?date={END}") == 1

    with _patched_site(handler) as session:
        rows, errors, forbidden = sfr.scrape_days(DAYS, workers=4)
    assert len(session.calls) == 2, session.calls


def test_asset_updated_at_not_published_at() -> None:
    payload = {
        "published_at": "2026-09-28T01:52:03Z",
        "publishedAt": "2026-09-28T01:52:03Z",
        "updated_at": "2026-12-29T18:05:44Z",
        "assets": [
            {
                "name": WINDOW_ASSET,
                "updated_at": "2026-12-29T18:05:44Z",
                "updatedAt": "2026-12-29T18:05:44Z",
            }
        ],
    }
    session = FakeGitHubSession(FakeResponse(200, payload=payload))
    got = last_good_window_updated_at(
        repo="mikelee1991-del/fishscraper-ingest",
        token="test-token",
        session=session,
    )
    assert got == datetime(2026, 12, 29, 18, 5, 44, tzinfo=timezone.utc)
    assert session.calls == [
        "https://api.github.com/repos/mikelee1991-del/fishscraper-ingest/releases/tags/fish-reports-latest"
    ]


def test_unknown_age_from_api_failures() -> None:
    missing_release = FakeGitHubSession(FakeResponse(404, payload={"message": "Not Found"}))
    try:
        last_good_window_updated_at(
            repo="mikelee1991-del/fishscraper-ingest",
            token="test-token",
            session=missing_release,
        )
    except FreshnessUnknown as exc:
        assert "missing" in str(exc).lower() or "cannot confirm" in str(exc).lower()
    else:
        raise AssertionError("missing release must be unknown age")

    missing_asset = FakeGitHubSession(
        FakeResponse(
            200,
            payload={
                "published_at": "2026-09-28T01:52:03Z",
                "assets": [{"name": "other.jsonl", "updated_at": "2026-12-29T18:05:44Z"}],
            },
        )
    )
    try:
        last_good_window_updated_at(
            repo="mikelee1991-del/fishscraper-ingest",
            token="test-token",
            session=missing_asset,
        )
    except FreshnessUnknown as exc:
        assert WINDOW_ASSET in str(exc)
    else:
        raise AssertionError("missing asset must be unknown age")

    api_error = FakeGitHubSession(error=requests.Timeout("github timed out"))
    try:
        last_good_window_updated_at(
            repo="mikelee1991-del/fishscraper-ingest",
            token="test-token",
            session=api_error,
        )
    except FreshnessUnknown as exc:
        assert "cannot confirm" in str(exc).lower() or "GitHub API" in str(exc)
    else:
        raise AssertionError("API error must be unknown age")


def test_all_403_fresh_publish_succeeds() -> None:
    handler = _http_handler({day.isoformat(): 403 for day in DAYS})
    updated = datetime.now(timezone.utc) - timedelta(hours=12)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        output = Path(tmp) / "github_output"
        output.write_text("")
        with _patched_site(handler, github_updated_at=updated) as session:
            code, stdout, stderr = _run_publish(
                path, extra_env={"GITHUB_OUTPUT": str(output)}
            )
        blob = stdout + stderr
        assert code == 0, blob
        assert "::warning::" in blob
        assert "hours" in blob
        assert updated.strftime("%Y-%m-%dT%H:%M:%SZ") in blob
        assert "skip_upload=true" in output.read_text()
        _assert_nothing_written(path)
        assert len(session.calls) == 2, session.calls


def test_all_403_older_than_36h_fails() -> None:
    handler = _http_handler({day.isoformat(): 403 for day in DAYS})
    updated = datetime(2026, 12, 29, 18, 5, 44, tzinfo=timezone.utc)
    now = updated + timedelta(hours=36, seconds=1)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        output = Path(tmp) / "github_output"
        output.write_text("")
        with _patched_site(handler, github_updated_at=updated):
            with patch.object(sfr, "datetime", wraps=datetime) as frozen:
                frozen.now.return_value = now
                # datetime.strptime must keep working for --start/--end.
                frozen.strptime.side_effect = datetime.strptime
                code, stdout, stderr = _run_publish(
                    path, extra_env={"GITHUB_OUTPUT": str(output)}
                )
        blob = stdout + stderr
        assert code != 0, blob
        assert "::error::" in blob
        assert "36.0003" in blob or "36.000" in blob or "hours old" in blob
        assert "2026-12-29T18:05:44Z" in blob
        assert "skip_upload=true" not in output.read_text()
        _assert_nothing_written(path)


def test_exact_36h_boundary_succeeds() -> None:
    updated = datetime(2026, 12, 29, 18, 5, 44, tzinfo=timezone.utc)
    now = updated + timedelta(hours=36)
    stdout = StringIO()
    with tempfile.TemporaryDirectory() as tmp:
        output = Path(tmp) / "github_output"
        output.write_text("")
        old = os.environ.get("GITHUB_OUTPUT")
        os.environ["GITHUB_OUTPUT"] = str(output)
        try:
            with redirect_stdout(stdout):
                handle_all_403_block(n_days=2, now=now, updated_at=updated)
        finally:
            if old is None:
                os.environ.pop("GITHUB_OUTPUT", None)
            else:
                os.environ["GITHUB_OUTPUT"] = old
        text = stdout.getvalue()
        assert "::warning::" in text
        assert "36 hours" in text
        assert "2026-12-29T18:05:44Z" in text
        assert "skip_upload=true" in output.read_text()

    handler = _http_handler({day.isoformat(): 403 for day in DAYS})
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        output = Path(tmp) / "github_output"
        output.write_text("")
        with _patched_site(handler, github_updated_at=updated):
            with patch.object(sfr, "datetime", wraps=datetime) as frozen:
                frozen.now.return_value = now
                frozen.strptime.side_effect = datetime.strptime
                code, stdout_text, stderr = _run_publish(
                    path, extra_env={"GITHUB_OUTPUT": str(output)}
                )
        blob = stdout_text + stderr
        assert code == 0, blob
        assert "::warning::" in blob
        assert "36 hours" in blob
        assert "2026-12-29T18:05:44Z" in blob
        _assert_nothing_written(path)


def test_unknown_age_fails_run() -> None:
    handler = _http_handler({day.isoformat(): 403 for day in DAYS})
    err = FreshnessUnknown(
        "Release fish-reports-latest is missing asset fish_reports_window.jsonl; "
        "cannot confirm last good publish age"
    )
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        with _patched_site(handler, github_error=err):
            code, stdout, stderr = _run_publish(path)
        blob = stdout + stderr
        assert code != 0, blob
        assert "::error::" in blob
        assert "cannot be determined" in blob or "cannot confirm" in blob
        _assert_nothing_written(path)


def test_mixed_403_and_other_errors_fail() -> None:
    def handler(url: str) -> FakeResponse:
        day = url.rsplit("date=", 1)[-1]
        if day == START:
            return FakeResponse(403, "forbidden")
        raise requests.Timeout("timed out")

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        with _patched_site(handler) as session:
            code, stdout, stderr = _run_publish(path)
        blob = stdout + stderr
        assert code != 0, blob
        assert "Refusing to publish an empty window" in blob
        assert "::warning::" not in blob
        _assert_nothing_written(path)
        assert len(session.calls) == 2, session.calls


def test_all_non_403_errors_fail() -> None:
    def handler(url: str) -> FakeResponse:
        day = url.rsplit("date=", 1)[-1]
        if day == START:
            raise requests.Timeout("timed out")
        return FakeResponse(503, "unavailable")

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        with _patched_site(handler):
            code, stdout, stderr = _run_publish(path)
        blob = stdout + stderr
        assert code != 0, blob
        assert "Refusing to publish an empty window" in blob
        _assert_nothing_written(path)

    def parse_boom(url: str) -> FakeResponse:
        return FakeResponse(200, "<html></html>")

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        with _patched_site(parse_boom):
            with patch.object(sfr, "parse_day_html", side_effect=ValueError("bad html")):
                code, stdout, stderr = _run_publish(path)
        blob = stdout + stderr
        assert code != 0, blob
        assert "Refusing to publish an empty window" in blob
        _assert_nothing_written(path)


def test_normal_success_still_publishes() -> None:
    handler = _http_handler({day.isoformat(): 200 for day in DAYS})
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        output = Path(tmp) / "github_output"
        output.write_text("")
        with _patched_site(handler) as session:
            code, stdout, stderr = _run_publish(
                path, extra_env={"GITHUB_OUTPUT": str(output)}
            )
        blob = stdout + stderr
        assert code == 0, blob
        assert path.exists()
        rows = [json.loads(line) for line in path.read_text().splitlines() if line]
        assert rows
        assert {row["date"] for row in rows} == {START, END}
        summary = json.loads(path.with_name("window_summary.json").read_text())
        assert summary["n_rows"] == len(rows)
        assert summary["error_days"] == []
        assert "skip_upload=true" not in output.read_text()
        assert len(session.calls) == 2, session.calls


def test_partial_failure_keeps_existing_behavior() -> None:
    def handler(url: str) -> FakeResponse:
        day = url.rsplit("date=", 1)[-1]
        if day == START:
            return FakeResponse(200, HTML.replace("__DATE__", day))
        return FakeResponse(403, "forbidden")

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / WINDOW_ASSET
        with _patched_site(handler):
            code, stdout, stderr = _run_publish(path)
        blob = stdout + stderr
        assert code != 0, blob
        assert path.exists()
        rows = [json.loads(line) for line in path.read_text().splitlines() if line]
        assert rows and all(row["date"] == START for row in rows)
        assert "Published" in blob and "failed" in blob
        assert "::warning::All" not in blob


def main() -> None:
    test_session_does_not_retry()
    test_403_requested_only_once()
    test_asset_updated_at_not_published_at()
    test_unknown_age_from_api_failures()
    test_all_403_fresh_publish_succeeds()
    test_all_403_older_than_36h_fails()
    test_exact_36h_boundary_succeeds()
    test_unknown_age_fails_run()
    test_mixed_403_and_other_errors_fail()
    test_all_non_403_errors_fail()
    test_normal_success_still_publishes()
    test_partial_failure_keeps_existing_behavior()
    print("test_fish_report_block: ok")


if __name__ == "__main__":
    main()
