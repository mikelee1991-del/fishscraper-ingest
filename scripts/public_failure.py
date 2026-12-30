#!/usr/bin/env python3
"""Print a public-safe failure summary from a captured log.

Emits only the Python exception class and file:line. Never prints
exception messages, row values, identifiers, coordinates, or tokens.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

FRAME = re.compile(r'^\s*File "([^"]+)", line (\d+)')
EXC = re.compile(r"^([A-Za-z_][A-Za-z0-9_\.]*)(?::\s*.*)?$")
TRACEBACK = "Traceback (most recent call last):"


def summarize(text: str) -> str | None:
    lines = text.splitlines()
    start = None
    for index, raw in enumerate(lines):
        if raw.strip() == TRACEBACK:
            start = index
    if start is None:
        return None
    last_file = ""
    last_line = ""
    final = ""
    for raw in lines[start + 1 :]:
        frame = FRAME.match(raw)
        if frame:
            last_file = Path(frame.group(1)).name
            last_line = frame.group(2)
            final = ""
            continue
        stripped = raw.strip()
        if not stripped or stripped.startswith("^") or raw.startswith(" "):
            continue
        final = stripped
    if not (last_file and last_line and final):
        return None
    match = EXC.match(final)
    if not match:
        return None
    name = match.group(1).split(".")[-1]
    if name in {"File", "Traceback"}:
        return None
    return f"python_failure {name} {last_file}:{last_line}"


def main() -> None:
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else None
    text = path.read_text(errors="replace") if path and path.exists() else ""
    line = summarize(text)
    if line:
        print(line)


if __name__ == "__main__":
    main()
