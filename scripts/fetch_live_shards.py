#!/usr/bin/env python3
"""Download live AIS shards from the private release and the legacy public release.

Fail closed: a missing private token, an unreadable release, or a partial
download exits non-zero before any merge. Prints only a fixed summary.
Never prints tokens, asset URLs, gh stderr, or file contents.
Never deletes release assets.

The collector replaces the active run's shard and status.json with
delete-then-upload. A size snapshot taken before a long download can go
stale. This script bulk-downloads, then retries only the files that
changed, vanished, or failed, accepting a file only when its size matches
a listing read for that attempt.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

LIVE_SHARD_RE = re.compile(r"^live-.+-ais_(\d{4}-\d{2}-\d{2})\.parquet$")
DAY_SHARD_RE = re.compile(r"^ais_(\d{4}-\d{2}-\d{2})(?:_.+)?\.parquet$")
STATUS_NAME = "status.json"

FAIL_MISSING_TOKEN = "missing token"
FAIL_PRIVATE_VIEW = "private release unreadable"
FAIL_PRIVATE_DOWNLOAD = "private download incomplete"
FAIL_LEGACY_VIEW = "legacy release unreadable"
FAIL_LEGACY_DOWNLOAD = "legacy download incomplete"

AUTH_MARKERS = (
    "http 401",
    "http 403",
    "bad credentials",
    "resource not accessible",
    "authentication",
    "permission",
    "requires authentication",
)


class FetchError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _retry_attempts() -> int:
    raw = os.environ.get("FETCH_RETRY_ATTEMPTS", "16")
    try:
        return max(1, int(raw))
    except ValueError:
        return 16


def _retry_wait() -> float:
    raw = os.environ.get("FETCH_RETRY_WAIT", "3")
    try:
        return max(0.0, float(raw))
    except ValueError:
        return 3.0


def _retry_window() -> float:
    raw = os.environ.get("FETCH_RETRY_WINDOW", "45")
    try:
        return max(0.0, float(raw))
    except ValueError:
        return 45.0


def _listing_gap() -> float:
    raw = os.environ.get("FETCH_LISTING_GAP", "3")
    try:
        return max(0.0, float(raw))
    except ValueError:
        return 3.0


def _is_shard_name(name: str) -> bool:
    return bool(LIVE_SHARD_RE.match(name) or DAY_SHARD_RE.match(name))


def _shard_day(name: str) -> str | None:
    match = LIVE_SHARD_RE.match(name) or DAY_SHARD_RE.match(name)
    return match.group(1) if match else None


def _run_gh(args: list[str], token: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["GH_TOKEN"] = token
    env["GITHUB_TOKEN"] = token
    env.pop("FISHSCRAPER_RELEASE_READ_TOKEN", None)
    return subprocess.run(
        ["gh", *args],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


def _auth_failure(proc: subprocess.CompletedProcess[str]) -> bool:
    blob = f"{proc.stdout}\n{proc.stderr}".lower()
    return any(marker in blob for marker in AUTH_MARKERS)


def view_release(repo: str, tag: str, token: str, fail_reason: str) -> list[dict]:
    proc = _run_gh(
        ["release", "view", tag, "-R", repo, "--json", "assets"],
        token,
    )
    if proc.returncode != 0:
        raise FetchError(fail_reason)
    try:
        payload = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError as exc:
        raise FetchError(fail_reason) from exc
    assets = payload.get("assets")
    if not isinstance(assets, list):
        raise FetchError(fail_reason)
    cleaned: list[dict] = []
    for item in assets:
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        if not isinstance(name, str) or not name or "/" in name or name.startswith("."):
            continue
        size = item.get("size")
        updated = item.get("updatedAt") or item.get("updated_at") or ""
        cleaned.append(
            {
                "name": name,
                "size": int(size)
                if isinstance(size, int) or (isinstance(size, str) and str(size).isdigit())
                else None,
                "updated_at": str(updated) if updated else "",
            }
        )
    return cleaned


def _listing_map(assets: list[dict]) -> dict[str, dict]:
    return {item["name"]: item for item in assets}


def bulk_download(repo: str, tag: str, token: str, dest: Path, fail_reason: str) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    proc = _run_gh(
        [
            "release",
            "download",
            tag,
            "-R",
            repo,
            "-p",
            "live-*.parquet",
            "-p",
            "ais_*.parquet",
            "-p",
            STATUS_NAME,
            "-D",
            str(dest),
            "--clobber",
        ],
        token,
    )
    if proc.returncode != 0 and _auth_failure(proc):
        raise FetchError(fail_reason)


def download_one(repo: str, tag: str, token: str, dest: Path, name: str, fail_reason: str) -> bool:
    proc = _run_gh(
        ["release", "download", tag, "-R", repo, "-p", name, "-D", str(dest), "--clobber"],
        token,
    )
    if proc.returncode != 0 and _auth_failure(proc):
        raise FetchError(fail_reason)
    return proc.returncode == 0 and (dest / name).is_file()


def _parquet_complete(path: Path) -> bool:
    try:
        size = path.stat().st_size
    except OSError:
        return False
    if size < 8:
        return False
    with path.open("rb") as fh:
        if fh.read(4) != b"PAR1":
            return False
        fh.seek(size - 4)
        if fh.read(4) != b"PAR1":
            return False
    try:
        import pyarrow.parquet as pq
    except ImportError:
        return True
    try:
        meta = pq.ParquetFile(path).metadata
        return meta is not None and meta.num_rows >= 0
    except Exception:
        return False


def _file_ok(path: Path, expected_size: int | None) -> bool:
    if not path.is_file():
        return False
    if expected_size is not None and path.stat().st_size != expected_size:
        return False
    if path.name.endswith(".parquet") and not _parquet_complete(path):
        return False
    if path.name == STATUS_NAME:
        try:
            json.loads(path.read_text())
        except Exception:
            return False
    return True


def _wanted_names(assets: list[dict]) -> list[str]:
    names = [item["name"] for item in assets if _is_shard_name(item["name"])]
    if any(item["name"] == STATUS_NAME for item in assets):
        names.append(STATUS_NAME)
    return names


def download_with_retries(
    *,
    repo: str,
    tag: str,
    token: str,
    dest: Path,
    start_names: list[str],
    view_fail: str,
    download_fail: str,
) -> dict[str, dict]:
    dest.mkdir(parents=True, exist_ok=True)
    if start_names:
        bulk_download(repo, tag, token, dest, view_fail)

    pending = list(start_names)
    accepted: dict[str, dict] = {}
    attempts = _retry_attempts()
    wait = _retry_wait()
    window = _retry_window()
    started = time.monotonic()
    attempt = 0

    while True:
        listing = _listing_map(view_release(repo, tag, token, view_fail))
        still: list[str] = []
        retry_download: list[str] = []
        for name in pending:
            asset = listing.get(name)
            path = dest / name
            if asset is None:
                still.append(name)
                if path.exists():
                    path.unlink()
                continue
            if _file_ok(path, asset.get("size")):
                accepted[name] = asset
                continue
            retry_download.append(name)
            still.append(name)

        if not still:
            return accepted

        attempt += 1
        elapsed = time.monotonic() - started
        if attempt >= attempts and elapsed >= window:
            break

        if retry_download:
            workers = min(8, len(retry_download))
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [
                    pool.submit(download_one, repo, tag, token, dest, name, view_fail)
                    for name in retry_download
                ]
                for fut in as_completed(futures):
                    fut.result()
        if wait:
            time.sleep(wait)
        pending = still

    listing = _listing_map(view_release(repo, tag, token, view_fail))
    for name in start_names:
        asset = listing.get(name)
        path = dest / name
        if asset is None or not _file_ok(path, asset.get("size")):
            raise FetchError(download_fail)
        accepted[name] = asset
    return accepted


def _wanted_assets(assets: list[dict]) -> tuple[list[dict], dict | None]:
    shards = [item for item in assets if _is_shard_name(item["name"])]
    status = next((item for item in assets if item["name"] == STATUS_NAME), None)
    return shards, status


def _parse_time(value: str) -> datetime | None:
    text = (value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def status_is_stale(
    status_path: Path | None,
    status_updated_at: str,
    shard_days: list[str],
    shard_updated: list[str],
) -> bool:
    if status_path is None or not status_path.is_file():
        return True
    newest_day = max(shard_days) if shard_days else ""
    newest_shard_time = None
    for stamp in shard_updated:
        parsed = _parse_time(stamp)
        if parsed and (newest_shard_time is None or parsed > newest_shard_time):
            newest_shard_time = parsed
    status_time = _parse_time(status_updated_at)
    checked = None
    try:
        payload = json.loads(status_path.read_text())
        if isinstance(payload, dict):
            checked = _parse_time(str(payload.get("checked_at") or ""))
            days = payload.get("days")
            if newest_day and isinstance(days, list) and days:
                latest_status_day = max(str(day) for day in days if day)
                if latest_status_day < newest_day:
                    return True
    except Exception:
        return True
    if newest_day and checked and checked.date().isoformat() < newest_day:
        return True
    if newest_shard_time and status_time and status_time < newest_shard_time:
        return True
    if newest_shard_time and checked and checked < newest_shard_time:
        return True
    return False


def _candidate_names(original: str, label: str) -> list[str]:
    day = _shard_day(original) or "1970-01-01"
    names = [original]
    if original.startswith("live-"):
        names.append(f"live-{label}-{original[5:]}")
    else:
        names.append(f"live-{label}-{original}")
    for index in range(2, 1000):
        names.append(f"live-{label}-{index}-ais_{day}.parquet")
    return names


def assemble_shards(sources: list[tuple[str, Path]], dest: Path) -> int:
    dest.mkdir(parents=True, exist_ok=True)
    used: set[str] = set()
    count = 0
    for label, folder in sources:
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob("*.parquet")):
            if not _is_shard_name(path.name):
                continue
            chosen = None
            for candidate in _candidate_names(path.name, label):
                if candidate in used or (dest / candidate).exists():
                    continue
                if not _is_shard_name(candidate):
                    continue
                chosen = candidate
                break
            if chosen is None:
                if label == "private":
                    raise FetchError(FAIL_PRIVATE_DOWNLOAD)
                raise FetchError(FAIL_LEGACY_DOWNLOAD)
            used.add(chosen)
            shutil.copy2(path, dest / chosen)
            count += 1
    return count


def fetch_source(
    *,
    repo: str,
    tag: str,
    token: str,
    dest: Path,
    view_fail: str,
    download_fail: str,
    require_token: bool,
) -> dict:
    if require_token and not token.strip():
        raise FetchError(FAIL_MISSING_TOKEN)
    if not token.strip():
        raise FetchError(view_fail)
    first = view_release(repo, tag, token, view_fail)
    gap = _listing_gap()
    if gap:
        time.sleep(gap)
    second = view_release(repo, tag, token, view_fail)
    start_names = sorted(set(_wanted_names(first)) | set(_wanted_names(second)))
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True, exist_ok=True)
    accepted = download_with_retries(
        repo=repo,
        tag=tag,
        token=token,
        dest=dest,
        start_names=start_names,
        view_fail=view_fail,
        download_fail=download_fail,
    )
    shards = [accepted[name] for name in start_names if _is_shard_name(name)]
    status = accepted.get(STATUS_NAME)
    local_shards = [path for path in dest.glob("*.parquet") if _is_shard_name(path.name)]
    if len([name for name in start_names if _is_shard_name(name)]) != len(shards):
        raise FetchError(download_fail)
    if any(not (dest / item["name"]).is_file() for item in shards):
        raise FetchError(download_fail)
    status_path = dest / STATUS_NAME
    return {
        "shard_count": len(shards),
        "shard_days": [day for day in (_shard_day(item["name"]) for item in shards) if day],
        "shard_updated": [item.get("updated_at") or "" for item in shards],
        "status_path": status_path if status_path.is_file() else None,
        "status_updated_at": (status or {}).get("updated_at") or "",
        "local_shard_files": len(local_shards),
    }


def write_github_output(path: Path | None, values: dict[str, str]) -> None:
    if path is None:
        return
    with path.open("a") as fh:
        for key, value in values.items():
            fh.write(f"{key}={value}\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private-repo", required=True)
    parser.add_argument("--legacy-repo", required=True)
    parser.add_argument("--tag", default="aisstream-live")
    parser.add_argument("--private-dir", type=Path, required=True)
    parser.add_argument("--legacy-dir", type=Path, required=True)
    parser.add_argument("--assemble-dir", type=Path, required=True)
    parser.add_argument("--github-output", type=Path, default=None)
    args = parser.parse_args()

    private_token = os.environ.get("FISHSCRAPER_RELEASE_READ_TOKEN", "")
    legacy_token = (
        os.environ.get("LEGACY_GH_TOKEN")
        or os.environ.get("GITHUB_TOKEN")
        or os.environ.get("GH_TOKEN")
        or ""
    )

    try:
        if not private_token.strip():
            raise FetchError(FAIL_MISSING_TOKEN)
        private = fetch_source(
            repo=args.private_repo,
            tag=args.tag,
            token=private_token,
            dest=args.private_dir,
            view_fail=FAIL_PRIVATE_VIEW,
            download_fail=FAIL_PRIVATE_DOWNLOAD,
            require_token=True,
        )
        legacy = fetch_source(
            repo=args.legacy_repo,
            tag=args.tag,
            token=legacy_token,
            dest=args.legacy_dir,
            view_fail=FAIL_LEGACY_VIEW,
            download_fail=FAIL_LEGACY_DOWNLOAD,
            require_token=False,
        )
        if args.assemble_dir.exists():
            shutil.rmtree(args.assemble_dir)
        assembled = assemble_shards(
            [("legacy", args.legacy_dir), ("private", args.private_dir)],
            args.assemble_dir,
        )
        shard_days = private["shard_days"] + legacy["shard_days"]
        shard_updated = private["shard_updated"] + legacy["shard_updated"]

        status_source = "none"
        status_path = None
        status_updated = ""
        if private["status_path"] is not None:
            status_source = "private"
            status_path = private["status_path"]
            status_updated = private["status_updated_at"]
        elif legacy["status_path"] is not None:
            status_source = "legacy"
            status_path = legacy["status_path"]
            status_updated = legacy["status_updated_at"]

        stale = status_is_stale(status_path, status_updated, shard_days, shard_updated)
        prefer_path = args.assemble_dir / STATUS_NAME
        if status_path is not None and not stale:
            shutil.copy2(status_path, prefer_path)
        elif prefer_path.exists():
            prefer_path.unlink()

        print(
            "live shards downloaded "
            f"private={private['shard_count']} "
            f"legacy={legacy['shard_count']} "
            f"assembled={assembled} "
            f"status={status_source} "
            f"stale={'true' if stale else 'false'}"
        )
        write_github_output(
            args.github_output,
            {
                "private_shards": str(private["shard_count"]),
                "legacy_shards": str(legacy["shard_count"]),
                "assembled_shards": str(assembled),
                "status_source": status_source,
                "status_stale": "true" if stale else "false",
                "have_shards": "true" if assembled else "false",
            },
        )
    except FetchError as exc:
        print(f"live shard download failed: {exc.reason}")
        print("failure step=Download_live_shards exit=1")
        print(
            f"::error::live shard download failed: {exc.reason}",
            file=sys.stderr,
        )
        raise SystemExit(1) from None
    except Exception as exc:
        import traceback

        print("live shard download failed: private download incomplete")
        print("failure step=Download_live_shards exit=1")
        frames = traceback.extract_tb(exc.__traceback__)
        if frames:
            last = frames[-1]
            print(
                f"python_failure {type(exc).__name__} {Path(last.filename).name}:{last.lineno}"
            )
        else:
            print(f"python_failure {type(exc).__name__} fetch_live_shards.py:0")
        print(
            "::error::live shard download failed: private download incomplete",
            file=sys.stderr,
        )
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
