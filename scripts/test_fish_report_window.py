#!/usr/bin/env python3
"""Trailing dock-report window is a full scrape with the consumer row shape."""

from __future__ import annotations

import json
import sys
import tempfile
from contextlib import redirect_stderr
from datetime import date, datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
import scrape_fish_reports as sfr  # noqa: E402
from config import FISH_REPORT_HEADERS, FISH_REPORT_USER_AGENT, TARGET_CITIES  # noqa: E402
from scrape_fish_reports import (  # noqa: E402
    WINDOW_ROW_KEYS,
    days_to_scrape,
    fish_report_session,
    parse_day_html,
    publish_window,
    trailing_window,
    window_row_ok,
)

HTML = """
<html><body>
<input type="date" id="dock-date" name="date" value="2026-09-28">
<div class="panel">
  <h2>San Pedro Fish Counts</h2>
  <table><tbody>
    <tr>
      <td><a href="/boats/freedom.php">Freedom</a><br>
          <a href="/landings/22nd.php">22nd Street Landing</a><br>San Pedro</td>
      <td>12 Anglers<br>1/2 Day</td>
      <td>10 Rockfish, 2 Lingcod, 1 Rockfish released</td>
    </tr>
  </tbody></table>
</div>
<div class="panel">
  <h2>San Diego Fish Counts</h2>
  <table><tbody>
    <tr>
      <td><a href="/boats/other.php">Other Boat</a></td>
      <td>4 Anglers</td>
      <td>3 Yellowtail</td>
    </tr>
  </tbody></table>
</div>
</body></html>
"""

CARD_HTML = """
<html><body>
<input type="date" id="dock-date" name="date" value="2026-09-28">
<section class="dock-city" id="san-pedro">
  <h2>San Pedro Fish Counts</h2>
  <ul class="dock-landings">
    <li class="spots-panel">
      <div class="dock-landing">
        <h3><a href="/charter_boats/freedom.php">Freedom</a></h3>
        <span class="dock-from"><a href="/landings/22nd.php">22nd Street Landing</a></span>
        <ul>
          <li>1/2 Day</li>
          <li><b>12</b> Anglers</li>
        </ul>
      </div>
      <ul class="fish-counts">
        <li>10 Rockfish</li>
        <li>2 Lingcod</li>
        <li><span>1 Rockfish <em>Released</em></span></li>
      </ul>
    </li>
  </ul>
</section>
<section class="dock-city" id="san-diego">
  <h2>San Diego Fish Counts</h2>
  <ul class="dock-landings">
    <li class="spots-panel">
      <div class="dock-landing">
        <h3><a href="/charter_boats/other.php">Other Boat</a></h3>
        <span class="dock-from">Other Landing</span>
        <ul>
          <li>Full Day</li>
          <li><b>4</b> Anglers</li>
        </ul>
      </div>
      <ul class="fish-counts"><li>3 Yellowtail</li></ul>
    </li>
  </ul>
</section>
</body></html>
"""

FALLBACK_HTML = """
<html><body>
<p class="dock-note">There are no boat counts to show for December 25, 2026. Here are the most recent ones before it.</p>
<input type="date" id="dock-date" name="date" value="2026-12-24">
<section class="dock-city" id="san-pedro">
  <h2>San Pedro Fish Counts</h2>
  <ul class="dock-landings">
    <li class="spots-panel">
      <div class="dock-landing">
        <h3><a href="/charter_boats/nativesun.php">Native Sun</a></h3>
        <span class="dock-from">22nd Street Landing</span>
        <ul>
          <li>3/4 Day</li>
          <li><b>41</b> Anglers</li>
        </ul>
      </div>
      <ul class="fish-counts"><li>10 Calico Bass</li></ul>
    </li>
  </ul>
</section>
</body></html>
"""

LEGACY_HTML_NO_DATE = """
<html><body>
<div class="panel">
  <h2>San Pedro Fish Counts</h2>
  <table><tbody>
    <tr>
      <td><a href="/boats/freedom.php">Freedom</a><br>
          <a href="/landings/22nd.php">22nd Street Landing</a><br>San Pedro</td>
      <td>12 Anglers<br>1/2 Day</td>
      <td>10 Rockfish, 2 Lingcod, 1 Rockfish released</td>
    </tr>
  </tbody></table>
</div>
</body></html>
"""

CARD_HTML_NO_DATE = CARD_HTML.replace(
    '<input type="date" id="dock-date" name="date" value="2026-09-28">\n',
    "",
)
CARD_HTML_BAD_DATE = CARD_HTML.replace('value="2026-09-28"', 'value="09/28/2026"')


class FakeResponse:
    def __init__(self, status_code: int, text: str = ""):
        self.status_code = status_code
        self.text = text

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(
                f"{self.status_code} Client Error for url: fake",
                response=self,
            )


class FakeSiteSession:
    """Counts dock-report GETs. Never opens a network socket."""

    def __init__(self, handler):
        self.handler = handler
        self.calls: list[str] = []

    def get(self, url, timeout=60):
        if "socalfishreports.com" not in url:
            raise AssertionError(f"unexpected URL {url}")
        self.calls.append(url)
        return self.handler(url)


def _assert_unreadable(html: str, day: date, needle: str) -> None:
    try:
        rows = parse_day_html(html, day)
    except ValueError as exc:
        message = str(exc)
        assert day.isoformat() in message, message
        assert needle in message, message
        assert "could not be read" in message, message
    else:
        raise AssertionError(f"unreadable page date must not yield rows: {rows}")


def _dated_card(day: date, boat: str = "Freedom") -> str:
    return CARD_HTML.replace('value="2026-09-28"', f'value="{day.isoformat()}"').replace(
        "Freedom", boat
    )


def test_page_date_checks() -> None:
    matching = date(2026, 9, 28)
    rows = parse_day_html(HTML, matching)
    assert len(rows) == 1, rows
    assert rows[0]["boat_name"] == "Freedom"
    cards = parse_day_html(CARD_HTML, matching)
    assert len(cards) == 1, cards
    assert cards[0]["date"] == matching.isoformat()

    mismatch_day = date(2026, 12, 25)
    stderr = StringIO()
    with redirect_stderr(stderr):
        skipped = parse_day_html(FALLBACK_HTML, mismatch_day)
    assert skipped == []
    log = stderr.getvalue()
    assert "2026-12-25" in log
    assert "2026-12-24" in log

    _assert_unreadable(CARD_HTML_NO_DATE, matching, "missing input#dock-date")
    _assert_unreadable(CARD_HTML_BAD_DATE, matching, "unparseable input#dock-date")
    _assert_unreadable(LEGACY_HTML_NO_DATE, matching, "missing input#dock-date")


def test_oldest_mismatch_skipped_then_matching_scrape() -> None:
    oldest = date(2026, 12, 24)
    newest = date(2026, 12, 25)
    window = [oldest, newest]
    fallback_for_oldest = FALLBACK_HTML.replace(
        'value="2026-12-24"', 'value="2026-12-23"'
    ).replace("December 25, 2026", "December 24, 2026")
    matching_newest = _dated_card(newest, "Native Sun")

    def first_handler(url: str) -> FakeResponse:
        day = url.rsplit("date=", 1)[-1]
        if day == oldest.isoformat():
            return FakeResponse(200, fallback_for_oldest)
        if day == newest.isoformat():
            return FakeResponse(200, matching_newest)
        raise AssertionError(url)

    session = FakeSiteSession(first_handler)
    stderr = StringIO()
    with patch.object(sfr, "fish_report_session", lambda: session), patch.object(
        sfr.time, "sleep", lambda *_args, **_kwargs: None
    ), redirect_stderr(stderr):
        rows, errors, forbidden = sfr.scrape_days(window, workers=1)
    assert errors == [], errors
    assert forbidden == [], forbidden
    assert [row["date"] for row in rows] == [newest.isoformat()]
    assert rows[0]["boat_name"] == "Native Sun"
    assert "2026-12-23" in stderr.getvalue()
    assert len(session.calls) == 2, session.calls

    matching_oldest = _dated_card(oldest, "Freedom")

    def later_handler(url: str) -> FakeResponse:
        day = url.rsplit("date=", 1)[-1]
        if day == oldest.isoformat():
            return FakeResponse(200, matching_oldest)
        raise AssertionError(url)

    later = FakeSiteSession(later_handler)
    with patch.object(sfr, "fish_report_session", lambda: later), patch.object(
        sfr.time, "sleep", lambda *_args, **_kwargs: None
    ):
        rows, errors, forbidden = sfr.scrape_days([oldest], workers=1)
    assert errors == [], errors
    assert forbidden == [], forbidden
    assert len(rows) == 1, rows
    assert rows[0]["date"] == oldest.isoformat()
    assert rows[0]["boat_name"] == "Freedom"


def test_missing_marker_mixed_with_403_fails_run() -> None:
    start = "2026-12-28"
    end = "2026-12-29"

    def handler(url: str) -> FakeResponse:
        day = url.rsplit("date=", 1)[-1]
        if day == start:
            return FakeResponse(403, "forbidden")
        return FakeResponse(200, LEGACY_HTML_NO_DATE)

    session = FakeSiteSession(handler)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "fish_reports_window.jsonl"
        argv = [
            "scrape_fish_reports.py",
            "--publish-window",
            str(path),
            "--start",
            start,
            "--end",
            end,
            "--days",
            "2",
            "--workers",
            "1",
        ]
        stdout = StringIO()
        stderr = StringIO()
        old_argv = sys.argv
        sys.argv = argv
        code = 0
        try:
            with patch.object(sfr, "fish_report_session", lambda: session), patch.object(
                sfr.time, "sleep", lambda *_args, **_kwargs: None
            ), patch.object(
                sfr,
                "handle_all_403_block",
                side_effect=AssertionError("missing marker must not use all-403 handling"),
            ), redirect_stderr(stderr):
                try:
                    sfr.main()
                except SystemExit as exc:
                    code = int(exc.code or 0)
        finally:
            sys.argv = old_argv
        blob = stdout.getvalue() + stderr.getvalue()
        assert code != 0, blob
        assert "Refusing to publish an empty window" in blob
        assert "could not be read" in blob
        assert end in blob
        assert "missing input#dock-date" in blob
        assert "::warning::All" not in blob
        assert not path.exists()
        assert not path.with_name("window_summary.json").exists()
        assert len(session.calls) == 2, session.calls


def main() -> None:
    hour15 = datetime(2026, 9, 28, 15, 15, tzinfo=timezone.utc)
    start, end, n = trailing_window(hour15)
    assert n == 21, n
    assert end.isoformat() == "2026-09-28", end
    assert start.isoformat() == "2026-09-08", start
    assert (end - start).days + 1 == 21

    # 00:15 UTC is still the previous Pacific evening (PDT, UTC-7).
    early = datetime(2026, 9, 28, 0, 15, tzinfo=timezone.utc)
    start, end, n = trailing_window(early)
    assert n == 2, n
    assert end.isoformat() == "2026-09-27", end
    assert start.isoformat() == "2026-09-26", start

    midday = datetime(2026, 9, 28, 10, 15, tzinfo=timezone.utc)
    start, end, n = trailing_window(midday)
    assert n == 2 and end.isoformat() == "2026-09-28"

    seen = {"2026-09-27"}
    fresh = days_to_scrape(start, end, seen, fresh=True)
    assert [d.isoformat() for d in fresh] == ["2026-09-27", "2026-09-28"]
    resumed = days_to_scrape(start, end, seen, fresh=False)
    assert [d.isoformat() for d in resumed] == ["2026-09-28"]

    day = end
    rows = parse_day_html(HTML, day)
    assert len(rows) == 1, rows
    row = rows[0]
    assert window_row_ok(row)
    assert row["date"] == day.isoformat()
    assert row["city"] == "San Pedro"
    assert row["city"] in TARGET_CITIES
    assert row["boat_name"] == "Freedom"
    assert row["anglers"] == 12
    assert row["total_fish_kept"] == 12
    assert row["species"][0]["species"] == "Rockfish"
    for key in WINDOW_ROW_KEYS:
        assert key in row, key
    assert all(r["city"] != "San Diego" for r in rows)

    other_day = day - timedelta(days=1)
    older_html = HTML.replace("San Pedro Fish Counts", "Long Beach Fish Counts").replace(
        'value="2026-09-28"', f'value="{other_day.isoformat()}"'
    )
    older = parse_day_html(older_html, other_day)
    assert older and older[0]["date"] == other_day.isoformat()
    assert older[0]["city"] == "Long Beach"

    cards = parse_day_html(CARD_HTML, day)
    assert len(cards) == 1, cards
    card = cards[0]
    assert window_row_ok(card)
    assert card["boat_name"] == "Freedom"
    assert card["boat_url"] == "/charter_boats/freedom.php"
    assert card["landing_name"] == "22nd Street Landing"
    assert card["city_line"] == "San Pedro, CA"
    assert card["anglers"] == 12
    assert card["trip_type"] == "1/2 Day"
    assert card["total_fish_kept"] == 12
    assert card["species"][-1] == {"species": "Rockfish", "count": 1, "released": True}
    assert all(r["city"] != "San Diego" for r in cards)

    fallback_day = datetime(2026, 12, 25).date()
    assert parse_day_html(FALLBACK_HTML, fallback_day) == []
    kept_fallback = parse_day_html(FALLBACK_HTML, datetime(2026, 12, 24).date())
    assert len(kept_fallback) == 1
    assert kept_fallback[0]["boat_name"] == "Native Sun"

    test_page_date_checks()
    test_oldest_mismatch_skipped_then_matching_scrape()
    test_missing_marker_mixed_with_403_fails_run()

    session = fish_report_session()
    firefox_ua = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) "
        "Gecko/20100101 Firefox/133.0"
    )
    assert FISH_REPORT_USER_AGENT == firefox_ua
    assert session.headers["User-Agent"] == FISH_REPORT_USER_AGENT
    assert session.headers["User-Agent"].startswith("Mozilla/5.0")
    assert "Firefox/133.0" in session.headers["User-Agent"]
    assert "FishScraper-research" not in session.headers["User-Agent"]
    assert session.headers["Accept"].startswith("text/html")
    assert session.headers["Cookie"] == "scfr_browser=1"
    assert FISH_REPORT_HEADERS["User-Agent"] == FISH_REPORT_USER_AGENT
    assert FISH_REPORT_HEADERS["Cookie"] == "scfr_browser=1"

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "fish_reports_window.jsonl"
        info = publish_window(rows + older, path)
        assert info["n_rows"] == 2
        assert info["n_dates"] == 2
        assert info["release_tag"] == "fish-reports-latest"
        assert path.name == "fish_reports_window.jsonl"
        loaded = [json.loads(line) for line in path.read_text().splitlines()]
        assert [r["date"] for r in loaded] == sorted(r["date"] for r in loaded)
        assert {r["date"] for r in loaded} == {day.isoformat(), other_day.isoformat()}
        # Republish replaces the file; it does not append a delta.
        publish_window(rows, path)
        loaded = [json.loads(line) for line in path.read_text().splitlines()]
        assert len(loaded) == 1
        assert loaded[0]["boat_name"] == "Freedom"

        try:
            publish_window([{"boat_name": "No Date"}], path)
        except SystemExit:
            pass
        else:
            raise AssertionError("row without a date must not publish")
        # Failed publish must not have replaced the good window.
        loaded = [json.loads(line) for line in path.read_text().splitlines()]
        assert loaded[0]["boat_name"] == "Freedom"

    print("test_fish_report_window: ok")


if __name__ == "__main__":
    main()
