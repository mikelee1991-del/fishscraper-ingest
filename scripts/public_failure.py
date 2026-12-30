#!/usr/bin/env python3
"""Print a public-safe failure summary from a captured log.

Emits only the Python exception class and file:line. Never prints
exception messages, row values, identifiers, coordinates, or tokens.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

FRAME = re.compile(r'File "([^"]+)", line (\d+)')
EXC = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*(?:Error|Exception|Exit|Interrupt|Warning)?)\b")


def summarize(text: str) -> str | None:
    last_file = ""
    last_line = ""
    last_exc = ""
    for raw in text.splitlines():
        frame = FRAME.search(raw)
        if frame:
            last_file = Path(frame.group(1)).name
            last_line = frame.group(2)
            continue
        stripped = raw.strip()
        match = EXC.match(stripped)
        if match and (stripped.endswith("Error") or ":" in stripped or stripped.endswith("Exit")):
            name = match.group(1)
            if name not in {"File", "Traceback"}:
                last_exc = name
    if last_exc and last_file and last_line:
        return f"python_failure {last_exc} {last_file}:{last_line}"
    if last_exc:
        return f"python_failure {last_exc} unknown:0"
    return None


def main() -> None:
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else None
    text = path.read_text(errors="replace") if path and path.exists() else ""
    line = summarize(text)
    if line:
        print(line)


if __name__ == "__main__":
    main()
