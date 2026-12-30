#!/usr/bin/env python3
"""Download live AIS shards from the private release and the legacy public release.

Fail closed: a missing private token, an unreadable release, or a partial
download exits non-zero before any merge. Prints only a fixed summary.
Never prints tokens, asset URLs, gh stderr, or file contents.
Never deletes release assets.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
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


class FetchError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _is_shard_name(name: str) -> bool:
    return bool(LIVE_SHARD_RE.match(name) or DAY_SHARD_RE.match(name))


def _shard_day(name: str) -> str | None:
    match = LIVE_SHARD_RE.match(name) or DAY_SHARD_RE.match(name)
    return match.group(1) if match else None


def _run_gh(args: list[str], token: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["GH_TOKEN"] = token
    env["GITHUB_TOKEN"] = token
    # Drop the private token from the child unless this call is the private read.
    env.pop("FISHSCRAPER_RELEASE_READ_TOKEN", None)
    return subprocess.run(
        ["gh", *args],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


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
                "size": int(size) if isinstance(size, int) or (isinstance(size, str) and str(size).isdigit()) else None,
                "updated_at": str(updated) if updated else "",
            }
        )
    return cleaned


def download_named_assets(
    *,
    repo: str,
    tag: str,
    token: str,
    dest: Path,
    assets: list[dict],
    fail_reason: str,
) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    for asset in assets:
        name = asset["name"]
        proc = _run_gh(
            ["release", "download", tag, "-R", repo, "-p", name, "-D", str(dest)],
            token,
        )
        path = dest / name
        if proc.returncode != 0 or not path.is_file():
            raise FetchError(fail_reason)
        expected = asset.get("size")
        if expected is not None and path.stat().st_size != expected:
            raise FetchError(fail_reason)
        if name.endswith(".parquet") and not _parquet_complete(path):
            raise FetchError(fail_reason)
        if name == STATUS_NAME:
            try:
                json.loads(path.read_text())
            except Exception as exc:
                raise FetchError(fail_reason) from exc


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
        return fh.read(4) == b"PAR1"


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
            name = path.name
            if name in used:
                name = f"live-{label}-{path.name}"
                if not _is_shard_name(name):
                    day = _shard_day(path.name) or "1970-01-01"
                    name = f"live-{label}-ais_{day}.parquet"
            used.add(name)
            shutil.copy2(path, dest / name)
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
    assets = view_release(repo, tag, token, view_fail)
    shards, status = _wanted_assets(assets)
    wanted = list(shards)
    if status is not None:
        wanted.append(status)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True, exist_ok=True)
    if wanted:
        download_named_assets(
            repo=repo,
            tag=tag,
            token=token,
            dest=dest,
            assets=wanted,
            fail_reason=download_fail,
        )
    local_shards = [path for path in dest.glob("*.parquet") if _is_shard_name(path.name)]
    if len(local_shards) != len(shards):
        raise FetchError(download_fail)
    status_path = dest / STATUS_NAME
    return {
        "shard_count": len(shards),
        "shard_days": [day for day in (_shard_day(item["name"]) for item in shards) if day],
        "shard_updated": [item.get("updated_at") or "" for item in shards],
        "status_path": status_path if status_path.is_file() else None,
        "status_updated_at": (status or {}).get("updated_at") or "",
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
        print(
            f"::error::live shard download failed: {exc.reason}",
            file=sys.stderr,
        )
        raise SystemExit(1) from None
    except Exception:
        print("live shard download failed: private download incomplete")
        print(
            "::error::live shard download failed: private download incomplete",
            file=sys.stderr,
        )
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
