#!/usr/bin/env python3
"""Scrape daily boat fish counts from socalfishreports.com for target cities.

The GitHub Release publisher writes a fresh trailing window to
``fish_reports_window.jsonl`` (every row in the window, not a delta and not
a resume against older shards). Private FishScraper replaces those calendar
dates from Release tag ``fish-reports-latest``.

Scheduled window (America/Los_Angeles end date):
  UTC hour 15 → 21 days
  any other hour → 2 days
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from threading import Lock
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from config import (  # noqa: E402
    DATA_RAW,
    FISH_REPORT_HEADERS,
    FISH_REPORT_URL,
    PILOT_REPORT_END,
    PILOT_REPORT_START,
    REQUEST_SLEEP_SEC,
    TARGET_CITIES,
)
from trips_io import iter_seen_dates  # noqa: E402

ANGLERS_RE = re.compile(r"(\d+)\s*Anglers?", re.I)
COUNT_RE = re.compile(
    r"(\d+)\s+([A-Za-z][A-Za-z0-9'/\- ]+?)(?=(?:,\s*\d+\s+[A-Za-z])|$)",
    re.I,
)
RELEASED_RE = re.compile(r"\breleased\b", re.I)
UP_TO_RE = re.compile(r"\s*\(up to[^)]*\)", re.I)
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
PACIFIC = ZoneInfo("America/Los_Angeles")
RELEASE_TAG = "fish-reports-latest"
WINDOW_ASSET = "fish_reports_window.jsonl"
# All-403 runs keep the last good Release unless that asset is older than this.
MAX_BLOCKED_PUBLISH_AGE = timedelta(hours=36)
GITHUB_API_VERSION = "2022-11-28"

# Keys private FishScraper merge_fish_report_window.py relies on, plus the
# fields the yearly shards have always carried.
WINDOW_ROW_KEYS = (
    "date",
    "city",
    "boat_name",
    "anglers",
    "trip_type",
    "dock_totals_raw",
    "species",
    "total_fish_kept",
    "source",
)


def daterange(start: date, end: date):
    cur = start
    while cur <= end:
        yield cur
        cur += timedelta(days=1)


def trailing_window(
    now: datetime | None = None,
    *,
    short_days: int = 2,
    long_days: int = 21,
    long_hour_utc: int = 15,
) -> tuple[date, date, int]:
    """Return (start, end, n_days) for the Release window.

    ``end`` is the current calendar date in America/Los_Angeles. The 15:00 UTC
    scheduled run (cron minute 15) uses ``long_days``; every other UTC hour
    uses ``short_days``. Both ends are inclusive.
    """
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    now_utc = now.astimezone(timezone.utc)
    end = now_utc.astimezone(PACIFIC).date()
    n_days = long_days if now_utc.hour == long_hour_utc else short_days
    n_days = max(1, int(n_days))
    start = end - timedelta(days=n_days - 1)
    return start, end, n_days


def days_to_scrape(
    start: date,
    end: date,
    seen: set[str] | None = None,
    *,
    fresh: bool = False,
) -> list[date]:
    """Dates to fetch. ``fresh`` ignores shards already on disk (full window)."""
    seen = seen or set()
    days = list(daterange(start, end))
    if fresh:
        return days
    return [d for d in days if d.isoformat() not in seen]


def parse_species(text: str) -> list[dict]:
    text = UP_TO_RE.sub("", (text or "").strip())
    if not text:
        return []
    out = []
    for m in COUNT_RE.finditer(text):
        count = int(m.group(1))
        name = m.group(2).strip(" ,")
        released = bool(RELEASED_RE.search(name))
        name = RELEASED_RE.sub("", name).strip(" ,")
        if not name:
            continue
        out.append({"species": name, "count": count, "released": released})
    return out


def dock_date_input(soup: BeautifulSoup):
    """The redesigned page's date marker, if the input is present."""
    return soup.select_one("input#dock-date[name='date']")


def report_page_date(soup: BeautifulSoup) -> str | None:
    """ISO date shown by the redesigned dock-totals page, if present."""
    inp = dock_date_input(soup)
    if inp:
        value = str(inp.get("value") or "").strip()
        if ISO_DATE_RE.match(value):
            return value
    return None


def unreadable_page_date_reason(soup: BeautifulSoup) -> str:
    """Why the page date cannot be read. Call only when report_page_date is None."""
    inp = dock_date_input(soup)
    if inp is None:
        return "missing input#dock-date"
    raw = str(inp.get("value") or "").strip()
    return f"unparseable input#dock-date value {raw!r}"


def _trip_row(
    *,
    day: date,
    city: str,
    boat_name: str,
    boat_url: str | None,
    landing_name: str,
    city_line: str,
    anglers: int | None,
    trip_type: str,
    totals_text: str,
) -> dict:
    species = parse_species(totals_text)
    kept = [s for s in species if not s["released"]]
    total_kept = sum(s["count"] for s in kept)
    fish_per_person = (total_kept / anglers) if anglers and anglers > 0 else None
    species_per_person = {
        s["species"]: (s["count"] / anglers) for s in kept if anglers and anglers > 0
    }
    return {
        "date": day.isoformat(),
        "city": city,
        "boat_name": boat_name,
        "boat_url": boat_url,
        "landing_name": landing_name,
        "city_line": city_line,
        "anglers": anglers,
        "trip_type": trip_type,
        "dock_totals_raw": totals_text,
        "species": species,
        "total_fish_kept": total_kept,
        "fish_per_person": fish_per_person,
        "species_per_person": species_per_person,
        "source": FISH_REPORT_URL + f"?date={day.isoformat()}",
    }


def _parse_card_layout(soup: BeautifulSoup, day: date) -> list[dict]:
    """Parse the 2026-12 dock-totals card layout (section.dock-city)."""
    rows_out: list[dict] = []
    for section in soup.select("section.dock-city"):
        h2 = section.find("h2")
        if not h2:
            continue
        title = h2.get_text(" ", strip=True)
        if not title.endswith("Fish Counts"):
            continue
        city = title.replace("Fish Counts", "").strip()
        if city not in TARGET_CITIES:
            continue
        for card in section.select("li.spots-panel"):
            boat_link = card.select_one(".dock-landing h3 a") or card.find("a")
            boat_name = boat_link.get_text(strip=True) if boat_link else ""
            boat_href = boat_link.get("href") if boat_link else None
            landing_el = card.select_one(".dock-from")
            landing_name = landing_el.get_text(" ", strip=True) if landing_el else ""
            trip_type = ""
            anglers = None
            trip_list = card.select_one(".dock-landing ul")
            if trip_list:
                for li in trip_list.find_all("li", recursive=False):
                    text = li.get_text(" ", strip=True)
                    anglers_m = ANGLERS_RE.search(text)
                    if anglers_m:
                        anglers = int(anglers_m.group(1))
                    elif text and not trip_type:
                        trip_type = text
            counts = card.select_one("ul.fish-counts")
            totals_bits = []
            if counts:
                for li in counts.find_all("li", recursive=False):
                    bit = li.get_text(" ", strip=True)
                    if bit:
                        totals_bits.append(bit)
            totals_text = ", ".join(totals_bits)
            rows_out.append(
                _trip_row(
                    day=day,
                    city=city,
                    boat_name=boat_name,
                    boat_url=boat_href,
                    landing_name=landing_name,
                    city_line=f"{city}, CA",
                    anglers=anglers,
                    trip_type=trip_type,
                    totals_text=totals_text,
                )
            )
    return rows_out


def _parse_table_layout(soup: BeautifulSoup, day: date) -> list[dict]:
    """Parse the legacy dock-totals table layout (div.panel)."""
    rows_out: list[dict] = []
    for panel in soup.select("div.panel"):
        h2 = panel.find("h2")
        if not h2:
            continue
        title = h2.get_text(" ", strip=True)
        if not title.endswith("Fish Counts"):
            continue
        city = title.replace("Fish Counts", "").strip()
        if city not in TARGET_CITIES:
            continue
        for tr in panel.select("table tbody tr"):
            tds = tr.find_all("td")
            if len(tds) < 3:
                continue
            boat_td, trip_td, totals_td = tds[0], tds[1], tds[2]
            boat_link = boat_td.find("a")
            boat_name = boat_link.get_text(strip=True) if boat_link else ""
            boat_href = boat_link.get("href") if boat_link else None
            landing_link = None
            for a in boat_td.find_all("a"):
                href = a.get("href") or ""
                if "/landings/" in href:
                    landing_link = a
                    break
            landing_name = landing_link.get_text(strip=True) if landing_link else ""
            city_line = ""
            bits = list(boat_td.stripped_strings)
            if bits:
                city_line = bits[-1]
            trip_text = trip_td.get_text("\n", strip=True)
            anglers_m = ANGLERS_RE.search(trip_text)
            anglers = int(anglers_m.group(1)) if anglers_m else None
            trip_lines = [ln.strip() for ln in trip_text.split("\n") if ln.strip()]
            trip_type = trip_lines[1] if len(trip_lines) > 1 else (trip_lines[0] if trip_lines else "")
            if anglers_m and trip_type.startswith(anglers_m.group(0)):
                trip_type = trip_type[len(anglers_m.group(0)) :].strip()
            totals_text = totals_td.get_text(" ", strip=True)
            rows_out.append(
                _trip_row(
                    day=day,
                    city=city,
                    boat_name=boat_name,
                    boat_url=boat_href,
                    landing_name=landing_name,
                    city_line=city_line,
                    anglers=anglers,
                    trip_type=trip_type,
                    totals_text=totals_text,
                )
            )
    return rows_out


def parse_day_html(html: str, day: date) -> list[dict]:
    soup = BeautifulSoup(html, "lxml")
    page_date = report_page_date(soup)
    requested = day.isoformat()
    # A missing or unreadable marker is not a day with no counts. Raise so
    # fetch_day / scrape_days take the existing non-403 error path.
    if page_date is None:
        reason = unreadable_page_date_reason(soup)
        raise ValueError(
            f"{requested}: page date could not be read ({reason}); "
            "refusing to publish rows for this date"
        )
    # Missing days fall back to the previous report date. Do not stamp those
    # rows with the requested calendar day.
    if page_date != requested:
        print(
            f"{requested}: page showed {page_date}; skipping fallback rows",
            file=sys.stderr,
            flush=True,
        )
        return []
    if soup.select("section.dock-city"):
        return _parse_card_layout(soup, day)
    return _parse_table_layout(soup, day)


def window_row_ok(row: object) -> bool:
    if not isinstance(row, dict):
        return False
    if not ISO_DATE_RE.match(str(row.get("date") or "")):
        return False
    if row.get("city") not in TARGET_CITIES:
        return False
    if not isinstance(row.get("species"), list):
        return False
    for key in WINDOW_ROW_KEYS:
        if key not in row:
            return False
    return True


def publish_window(rows: list[dict], path: Path) -> dict:
    """Write every row of a fresh scrape. Overwrites the file (not a delta)."""
    bad = [row for row in rows if not window_row_ok(row)]
    if bad:
        raise SystemExit(
            f"Refusing to publish fish_reports_window.jsonl: {len(bad)} row(s) "
            "missing date/city/species shape"
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted(rows, key=lambda row: (str(row["date"]), str(row.get("city") or ""), str(row.get("boat_name") or "")))
    lines = [json.dumps(row, ensure_ascii=False) for row in ordered]
    text = ("\n".join(lines) + "\n") if lines else ""
    tmp = path.with_suffix(path.suffix + ".partial")
    tmp.write_text(text)
    tmp.replace(path)
    dates = sorted({str(row["date"]) for row in ordered})
    info = {
        "path": str(path),
        "n_rows": len(ordered),
        "n_dates": len(dates),
        "dates_present": dates,
        "asset": path.name,
        "release_tag": "fish-reports-latest",
    }
    return info


def fish_report_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(FISH_REPORT_HEADERS)
    # One attempt per request. A 403 must not be retried by urllib3.
    adapter = HTTPAdapter(max_retries=0)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def is_http_403(exc: BaseException) -> bool:
    """True when the failure is an HTTP 403 from the dock-report site."""
    response = getattr(exc, "response", None)
    return getattr(response, "status_code", None) == 403


def fetch_day(session: requests.Session, day: date) -> list[dict]:
    url = f"{FISH_REPORT_URL}?date={day.isoformat()}"
    r = session.get(url, timeout=60)
    r.raise_for_status()
    return parse_day_html(r.text, day)


def scrape_days(
    days: list[date], *, workers: int
) -> tuple[list[dict], list[str], list[str]]:
    """Fetch each day. Returns (rows, error dates, HTTP 403 dates).

    Each date is requested at most once. Does not write shards.
    """
    write_lock = Lock()
    rows: list[dict] = []
    errors: list[str] = []
    forbidden: list[str] = []
    workers = max(1, int(workers))

    def _job(day: date) -> tuple[str, list[dict], str | None, bool]:
        session = fish_report_session()
        try:
            found = fetch_day(session, day)
        except Exception as exc:
            time.sleep(REQUEST_SLEEP_SEC * 3)
            return day.isoformat(), [], str(exc), is_http_403(exc)
        time.sleep(REQUEST_SLEEP_SEC)
        return day.isoformat(), found, None, False

    def _take(day_iso: str, found: list[dict], err: str | None, blocked: bool) -> None:
        with write_lock:
            if err:
                errors.append(day_iso)
                if blocked:
                    forbidden.append(day_iso)
                print(f"[warn] {day_iso}: {err}", file=sys.stderr, flush=True)
            else:
                rows.extend(found)
                print(f"{day_iso}: {len(found)} trips", file=sys.stderr, flush=True)

    if workers == 1:
        for day in days:
            _take(*_job(day))
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_job, day) for day in days]
            for fut in as_completed(futs):
                _take(*fut.result())
    return rows, errors, forbidden


class FreshnessUnknown(Exception):
    """Last good fish_reports_window.jsonl age could not be confirmed."""


def parse_github_timestamp(raw: str) -> datetime:
    text = str(raw or "").strip()
    if not text:
        raise FreshnessUnknown("empty GitHub timestamp")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise FreshnessUnknown(f"unparseable GitHub timestamp {raw!r}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def github_api_token() -> str:
    return (os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or "").strip()


def last_good_window_updated_at(
    *,
    repo: str | None = None,
    token: str | None = None,
    session: requests.Session | None = None,
) -> datetime:
    """Return updated_at of asset fish_reports_window.jsonl on fish-reports-latest.

    Uses the asset timestamp, not the Release published_at (that date stays
    at the original September publish while assets are replaced).
    """
    repo = (repo if repo is not None else os.environ.get("GITHUB_REPOSITORY") or "").strip()
    token = github_api_token() if token is None else str(token).strip()
    if not repo:
        raise FreshnessUnknown(
            "GITHUB_REPOSITORY is not set; cannot confirm last good publish age"
        )
    if not token:
        raise FreshnessUnknown(
            "GITHUB_TOKEN is not set; cannot confirm last good publish age"
        )
    url = f"https://api.github.com/repos/{repo}/releases/tags/{RELEASE_TAG}"
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": GITHUB_API_VERSION,
    }
    own_session = session is None
    sess = session or requests.Session()
    try:
        try:
            response = sess.get(url, headers=headers, timeout=30)
        except Exception as exc:
            raise FreshnessUnknown(
                f"GitHub API error looking up release {RELEASE_TAG}: {exc}"
            ) from exc
        if response.status_code == 404:
            raise FreshnessUnknown(
                f"Release tag {RELEASE_TAG} is missing; cannot confirm last good publish age"
            )
        if response.status_code != 200:
            raise FreshnessUnknown(
                f"GitHub API returned HTTP {response.status_code} for release "
                f"{RELEASE_TAG}; cannot confirm last good publish age"
            )
        try:
            payload = response.json()
        except Exception as exc:
            raise FreshnessUnknown(
                f"GitHub API returned invalid JSON for release {RELEASE_TAG}: {exc}"
            ) from exc
    finally:
        if own_session:
            sess.close()
    assets = payload.get("assets") if isinstance(payload, dict) else None
    if not isinstance(assets, list):
        raise FreshnessUnknown(
            f"Release {RELEASE_TAG} has no asset list; cannot confirm last good publish age"
        )
    match = next(
        (
            asset
            for asset in assets
            if isinstance(asset, dict) and asset.get("name") == WINDOW_ASSET
        ),
        None,
    )
    if match is None:
        raise FreshnessUnknown(
            f"Release {RELEASE_TAG} is missing asset {WINDOW_ASSET}; "
            "cannot confirm last good publish age"
        )
    raw = match.get("updated_at") or match.get("updatedAt")
    if not raw:
        raise FreshnessUnknown(
            f"Asset {WINDOW_ASSET} on {RELEASE_TAG} has no updated_at; "
            "cannot confirm last good publish age"
        )
    return parse_github_timestamp(str(raw))


def format_age_hours(age: timedelta) -> str:
    hours = age.total_seconds() / 3600.0
    text = f"{hours:.4f}".rstrip("0").rstrip(".")
    return text or "0"


def write_github_output(name: str, value: str) -> None:
    path = os.environ.get("GITHUB_OUTPUT")
    if not path:
        return
    with open(path, "a", encoding="utf-8") as out:
        out.write(f"{name}={value}\n")


def all_requested_dates_forbidden(
    days: list[date], errors: list[str], forbidden: list[str]
) -> bool:
    if not days:
        return False
    requested = {day.isoformat() for day in days}
    return requested == set(errors) == set(forbidden)


def handle_all_403_block(
    *,
    n_days: int,
    now: datetime | None = None,
    updated_at: datetime | None = None,
) -> None:
    """Leave the last good Release untouched after an all-403 window.

    Succeeds with a warning when the asset is at most 36 hours old.
    Fails when the asset is older than 36 hours or its age is unknown.
    """
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    now = now.astimezone(timezone.utc)
    if updated_at is None:
        try:
            updated_at = last_good_window_updated_at()
        except FreshnessUnknown as exc:
            print(
                f"::error::All {n_days} requested dates returned HTTP 403, and "
                f"last good publish age cannot be determined: {exc}",
                flush=True,
            )
            sys.exit(1)
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=timezone.utc)
    updated_at = updated_at.astimezone(timezone.utc)
    age = now - updated_at
    age_hours = format_age_hours(age)
    stamp = updated_at.strftime("%Y-%m-%dT%H:%M:%SZ")
    if age > MAX_BLOCKED_PUBLISH_AGE:
        print(
            f"::error::All {n_days} requested dates returned HTTP 403. Last good "
            f"publish of {WINDOW_ASSET} is {age_hours} hours old "
            f"(updated_at={stamp}), which is more than 36 hours. Leaving the "
            f"release untouched and failing the run.",
            flush=True,
        )
        sys.exit(1)
    print(
        f"::warning::All {n_days} requested dates returned HTTP 403 from "
        f"socalfishreports.com. Leaving last good release asset and notes "
        f"untouched. Last good publish of {WINDOW_ASSET} is {age_hours} hours "
        f"old (updated_at={stamp}).",
        flush=True,
    )
    write_github_output("skip_upload", "true")
    write_github_output("blocked", "true")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start", default=None, help="Inclusive start YYYY-MM-DD (default: trailing window or PILOT_REPORT_START)")
    ap.add_argument("--end", default=None)
    ap.add_argument(
        "--days",
        type=int,
        default=None,
        help="Trailing Pacific days ending today. Overrides the UTC-hour 21/2 rule.",
    )
    ap.add_argument(
        "--out-dir",
        type=Path,
        default=DATA_RAW / "fish_reports" / "by_year",
        help="Directory for trips_YYYY.jsonl shards (ignored with --publish-window)",
    )
    ap.add_argument(
        "--publish-window",
        type=Path,
        default=None,
        help="Write a fresh full-window JSONL (fish_reports_window.jsonl) and do not resume",
    )
    ap.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Parallel day scrapes (be polite to socalfishreports.com)",
    )
    args = ap.parse_args()

    now = datetime.now(timezone.utc)
    window_start, window_end, _window_n = trailing_window(now)
    if args.days is not None:
        end = datetime.strptime(args.end, "%Y-%m-%d").date() if args.end else window_end
        n_days = max(1, int(args.days))
        start = (
            datetime.strptime(args.start, "%Y-%m-%d").date()
            if args.start
            else end - timedelta(days=n_days - 1)
        )
    elif args.publish_window is not None:
        start = datetime.strptime(args.start, "%Y-%m-%d").date() if args.start else window_start
        end = datetime.strptime(args.end, "%Y-%m-%d").date() if args.end else window_end
        n_days = (end - start).days + 1
    else:
        start = datetime.strptime(args.start or PILOT_REPORT_START, "%Y-%m-%d").date()
        end = datetime.strptime(args.end or PILOT_REPORT_END, "%Y-%m-%d").date()
        n_days = (end - start).days + 1

    fresh = args.publish_window is not None
    if fresh:
        days = days_to_scrape(start, end, seen=set(), fresh=True)
        print(
            f"Fresh window {start.isoformat()} → {end.isoformat()} "
            f"({n_days} days, utc_hour={now.hour}, workers={args.workers})",
            file=sys.stderr,
            flush=True,
        )
        rows, errors, forbidden = scrape_days(days, workers=args.workers)
        if errors and not rows:
            if all_requested_dates_forbidden(days, errors, forbidden):
                handle_all_403_block(n_days=len(days), now=now)
                return
            print(
                f"Refusing to publish an empty window: all {len(errors)} days failed",
                file=sys.stderr,
            )
            sys.exit(1)
        info = publish_window(rows, args.publish_window)
        info.update(
            {
                "requested_start": start.isoformat(),
                "requested_end": end.isoformat(),
                "requested_days": n_days,
                "utc_hour": now.hour,
                "error_days": sorted(errors),
            }
        )
        summary_path = args.publish_window.with_name("window_summary.json")
        summary_path.write_text(json.dumps(info, indent=2) + "\n")
        print(json.dumps(info))
        if errors:
            print(
                f"Published {info['n_rows']} rows but {len(errors)} day(s) failed: {errors}",
                file=sys.stderr,
            )
            sys.exit(1)
        return

    args.out_dir.mkdir(parents=True, exist_ok=True)
    seen_dates = iter_seen_dates(args.out_dir)
    legacy = DATA_RAW / "fish_reports" / "trips.jsonl"
    if legacy.exists():
        seen_dates |= iter_seen_dates(legacy)
    days = days_to_scrape(start, end, seen_dates, fresh=False)
    print(
        f"Days to scrape: {len(days)} (already have {len(seen_dates)}; "
        f"workers={args.workers})"
    )

    write_lock = Lock()
    workers = max(1, int(args.workers))

    def _job(day: date) -> tuple[str, int, str | None]:
        session = fish_report_session()
        try:
            rows = fetch_day(session, day)
        except Exception as e:
            time.sleep(REQUEST_SLEEP_SEC * 3)
            return day.isoformat(), 0, str(e)
        shard = args.out_dir / f"trips_{day.year}.jsonl"
        with write_lock:
            with shard.open("a") as out:
                for row in rows:
                    out.write(json.dumps(row, ensure_ascii=False) + "\n")
                out.flush()
        time.sleep(REQUEST_SLEEP_SEC)
        return day.isoformat(), len(rows), None

    row_counter = {"n": 0}
    err_counter = {"n": 0}

    def _run(day: date) -> None:
        d, n, err = _job(day)
        if err:
            err_counter["n"] += 1
            print(f"[warn] {d}: {err}", file=sys.stderr, flush=True)
        else:
            row_counter["n"] += n
            print(f"{d}: {n} trips", flush=True)

    if workers == 1:
        for day in days:
            _run(day)
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_run, day) for day in days]
            for fut in as_completed(futs):
                fut.result()

    print(
        f"Wrote/updated {args.out_dir} (+{row_counter['n']} new rows; "
        f"{err_counter['n']} day errors)"
    )


if __name__ == "__main__":
    main()
