#!/usr/bin/env python3
"""Allow-list filter for public Actions logs.

Ingest logs on this repository are world-readable. Print only fixed
summaries. Drop script output, tracebacks, diffs, tokens, vessel
identifiers, and coordinates (including values with fewer than 3 decimals).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

# Fixed summaries the ingest workflow is allowed to emit.
ALLOW = tuple(
    re.compile(pattern)
    for pattern in (
        r"^dependencies installed$",
        r"^changed=(true|false)$",
        r"^merged=(true|false)$",
        r"^archive_ready=(true|false)$",
        r"^archive_days=\d+$",
        r"^ais_daily restore complete$",
        r"^ais_daily restore failed$",
        r"^live shards downloaded private=\d+ legacy=\d+ assembled=\d+ status=(private|legacy|none) stale=(true|false)$",
        r"^live shard download failed: (missing token|private release unreadable|private download incomplete|legacy release unreadable|legacy download incomplete)$",
        r"^live merge complete merged=(true|false)$",
        r"^live merge skipped$",
        r"^live status refreshed$",
        r"^live status refresh failed$",
        r"^pilot_ais_end changed=(true|false)$",
        r"^fish reports pulled$",
        r"^homeport summary built$",
        r"^catch trends built$",
        r"^rebuild complete$",
        r"^rebuild skipped days=\d+$",
        r"^origin=ssh FishScraper$",
        r"^No committed outputs changed\.$",
        r"^Rebase ok\.$",
        r"^Rebase conflicted with origin; prefer this job's rebuild\.$",
        r"^push complete$",
        r"^push failed$",
        r"^boatboard_spots: no previous file; keeping join output$",
        r"^boatboard_spots: traffic unchanged; kept previous file$",
        r"^boatboard_spots: traffic content changed$",
        r"^boatboard_spots: compare could not parse JSON$",
        r"^::warning::Legacy private ais-daily-archive fallback failed\. Public archive is the only ais_daily source\.$",
        r"^::warning::build_courses_data\.py failed; map commit continues\.$",
        r"^::warning::map_boatboard_traffic\.py failed; restoring previous spots file\. AIS/map commit continues\.$",
        r"^::warning::boatboard spots compare failed; restoring previous spots file\. AIS/map commit continues\.$",
        r"^::error::ais_daily restore failed$",
        r"^::error::command failed\. Output omitted from the public log\.$",
        r"^failure step=[A-Za-z0-9_ .:+-]+ exit=\d+$",
        r"^python_failure [A-Za-z_][A-Za-z0-9_]* [A-Za-z0-9_.-]+:\d+$",
        r"^::error::origin is not the FishScraper SSH remote\.$",
        r"^::error::live shard download failed: (missing token|private release unreadable|private download incomplete|legacy release unreadable|legacy download incomplete)$",
        r"^ais_daily has \d+ days \(<3500\)\. Skip rebuild so 2015\+ map docs are not replaced with a 2024 slice\.$",
    )
)

DENY = re.compile(
    r"("
    r"\b\d{9}\b"  # MMSI-like
    r"|-?\d{1,3}\.\d+"  # coordinates, including <3 decimals
    r"|\b(boat_name|latitude|longitude|vessel_name|call_sign|ais_vessel_name)\b"
    r"|ghp_[A-Za-z0-9]+"
    r"|github_pat_[A-Za-z0-9_]+"
    r"|Bearer\s+\S+"
    r"|Traceback \(most recent call last\)"
    r"|^\s*File \""
    r")",
    re.I,
)


def allowed_line(line: str) -> bool:
    text = line.rstrip("\n")
    if not text or len(text) > 240:
        return False
    if DENY.search(text):
        return False
    return any(pattern.match(text) for pattern in ALLOW)


def safe_lines(text: str):
    for line in text.splitlines():
        if allowed_line(line):
            yield line


def main() -> None:
    path = Path(sys.argv[1])
    text = path.read_text(errors="replace") if path.exists() else ""
    for line in safe_lines(text):
        print(line)


if __name__ == "__main__":
    main()
