#!/usr/bin/env python3
"""Live shard download fails closed and never talks to the network."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "fetch_live_shards.py"
PRIVATE_REPO = "mikelee1991-del/FishScraper"
LEGACY_REPO = "mikelee1991-del/aisstream-collector"
TOKEN = "test-private-read-token-value"
LEGACY_TOKEN = "test-legacy-actions-token"
POSITION_MARKERS = ("33.8", "33.84", "-118.3", "latitude", "longitude")


def _parquet_bytes(tag: bytes) -> bytes:
    body = b"PAR1" + tag + b"PAR1"
    return body


FAKE_GH = r'''#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

log = Path(os.environ["GH_FAKE_LOG"])
log.write_text(log.read_text() + " ".join(sys.argv[1:]) + "\n" if log.exists() else " ".join(sys.argv[1:]) + "\n")

args = sys.argv[1:]
if args[:2] == ["release", "delete-asset"] or "delete-asset" in args:
    sys.stderr.write("delete-asset is forbidden in tests\n")
    sys.exit(2)

store = Path(os.environ["GH_FAKE_STORE"])
mode = os.environ.get("GH_FAKE_MODE", "ok")
repo = ""
tag = ""
pattern = ""
dest = ""
i = 0
while i < len(args):
    if args[i] in ("-R", "--repo") and i + 1 < len(args):
        repo = args[i + 1]
        i += 2
        continue
    if args[i] in ("-p", "--pattern") and i + 1 < len(args):
        pattern = args[i + 1]
        i += 2
        continue
    if args[i] in ("-D", "--dir") and i + 1 < len(args):
        dest = args[i + 1]
        i += 2
        continue
    i += 1
if len(args) >= 3 and args[0] == "release":
    tag = args[2]

token = os.environ.get("GH_TOKEN", "")
if repo.endswith("/FishScraper") and token != os.environ.get("EXPECT_PRIVATE_TOKEN", ""):
    sys.stderr.write("private release auth failed\n")
    sys.exit(1)
if repo.endswith("/aisstream-collector") and token != os.environ.get("EXPECT_LEGACY_TOKEN", ""):
    sys.stderr.write("legacy release auth failed\n")
    sys.exit(1)

repo_dir = store / repo.replace("/", "__")
if args[:2] == ["release", "view"]:
    if mode == "private-unreadable" and repo.endswith("/FishScraper"):
        sys.stderr.write("HTTP 404 private release missing\n")
        sys.exit(1)
    if mode == "legacy-unreadable" and repo.endswith("/aisstream-collector"):
        sys.stderr.write("HTTP 404 legacy release missing\n")
        sys.exit(1)
    assets = []
    if repo_dir.is_dir():
        for path in sorted(repo_dir.iterdir()):
            if path.is_file():
                assets.append({
                    "name": path.name,
                    "size": path.stat().st_size,
                    "updatedAt": "2026-12-23T00:00:00Z",
                })
    print(json.dumps({"assets": assets}))
    sys.exit(0)

if args[:2] == ["release", "download"]:
    src = repo_dir / pattern
    if mode == "partial-private" and repo.endswith("/FishScraper") and pattern.endswith(".parquet"):
        # Download only the first private shard, then fail the rest by writing a short file.
        names = sorted(p.name for p in repo_dir.glob("live-*.parquet"))
        if names and pattern == names[-1]:
            Path(dest).mkdir(parents=True, exist_ok=True)
            (Path(dest) / pattern).write_bytes(b"PAR1")
            sys.exit(0)
    if not src.is_file():
        sys.stderr.write("asset missing\n")
        sys.exit(1)
    Path(dest).mkdir(parents=True, exist_ok=True)
    (Path(dest) / pattern).write_bytes(src.read_bytes())
    sys.exit(0)

sys.stderr.write("unsupported gh command\n")
sys.exit(1)
'''


def _write_release(store: Path, repo: str, files: dict[str, bytes]) -> None:
    folder = store / repo.replace("/", "__")
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (folder / name).write_bytes(data)


def _run(tmp: Path, *, token: str | None, mode: str = "ok") -> subprocess.CompletedProcess[str]:
    bindir = tmp / "bin"
    bindir.mkdir(exist_ok=True)
    gh = bindir / "gh"
    gh.write_text(FAKE_GH)
    gh.chmod(gh.stat().st_mode | stat.S_IEXEC)
    env = os.environ.copy()
    env["PATH"] = f"{bindir}:{env.get('PATH', '')}"
    env["GH_FAKE_LOG"] = str(tmp / "gh.log")
    env["GH_FAKE_STORE"] = str(tmp / "store")
    env["GH_FAKE_MODE"] = mode
    env["EXPECT_PRIVATE_TOKEN"] = TOKEN
    env["EXPECT_LEGACY_TOKEN"] = LEGACY_TOKEN
    env["LEGACY_GH_TOKEN"] = LEGACY_TOKEN
    env["GITHUB_TOKEN"] = LEGACY_TOKEN
    if token is None:
        env.pop("FISHSCRAPER_RELEASE_READ_TOKEN", None)
    else:
        env["FISHSCRAPER_RELEASE_READ_TOKEN"] = token
    out = tmp / "github_output"
    return subprocess.run(
        [
            "python3",
            str(SCRIPT),
            "--private-repo",
            PRIVATE_REPO,
            "--legacy-repo",
            LEGACY_REPO,
            "--tag",
            "aisstream-live",
            "--private-dir",
            str(tmp / "private"),
            "--legacy-dir",
            str(tmp / "legacy"),
            "--assemble-dir",
            str(tmp / "assemble"),
            "--github-output",
            str(out),
        ],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


def _assert_clean_output(proc: subprocess.CompletedProcess[str]) -> None:
    blob = proc.stdout + proc.stderr
    assert TOKEN not in blob
    assert LEGACY_TOKEN not in blob
    for marker in POSITION_MARKERS:
        assert marker not in blob
    assert "delete-asset" not in blob


def _seed_both(store: Path, *, private_shards: bool = True) -> None:
    private_files = {
        "status.json": json.dumps(
            {"status": "ok", "checked_at": "2026-12-29T00:00:00Z", "days": ["2026-12-29"]}
        ).encode()
    }
    if private_shards:
        private_files["live-9-ais_2026-12-29.parquet"] = _parquet_bytes(b"private")
    _write_release(store, PRIVATE_REPO, private_files)
    _write_release(
        store,
        LEGACY_REPO,
        {
            "live-1-ais_2026-08-30.parquet": _parquet_bytes(b"legacy-a"),
            "live-2-ais_2026-12-23.parquet": _parquet_bytes(b"legacy-b"),
            "status.json": json.dumps(
                {"status": "ok", "checked_at": "2026-12-23T00:00:00Z", "days": ["2026-12-23"]}
            ).encode(),
        },
    )


def main() -> None:
    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        store = tmp / "store"
        _seed_both(store)
        missing = _run(tmp, token=None)
        assert missing.returncode != 0
        assert "missing token" in missing.stdout
        _assert_clean_output(missing)
        assert not (tmp / "assemble").exists() or not any((tmp / "assemble").glob("*.parquet"))

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        unread = _run(tmp, token=TOKEN, mode="private-unreadable")
        assert unread.returncode != 0
        assert "private release unreadable" in unread.stdout
        _assert_clean_output(unread)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        partial = _run(tmp, token=TOKEN, mode="partial-private")
        assert partial.returncode != 0
        assert "private download incomplete" in partial.stdout
        _assert_clean_output(partial)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store", private_shards=False)
        empty_private = _run(tmp, token=TOKEN)
        assert empty_private.returncode == 0, empty_private.stderr
        assert "private=0" in empty_private.stdout
        assert "legacy=2" in empty_private.stdout
        assembled = list((tmp / "assemble").glob("*.parquet"))
        assert len(assembled) == 2
        _assert_clean_output(empty_private)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        both = _run(tmp, token=TOKEN)
        assert both.returncode == 0, both.stderr + both.stdout
        assert "private=1" in both.stdout
        assert "legacy=2" in both.stdout
        assert "assembled=3" in both.stdout
        names = sorted(p.name for p in (tmp / "assemble").glob("*.parquet"))
        assert names == [
            "live-1-ais_2026-08-30.parquet",
            "live-2-ais_2026-12-23.parquet",
            "live-9-ais_2026-12-29.parquet",
        ]
        assert (tmp / "assemble" / "status.json").is_file()
        log = (tmp / "gh.log").read_text()
        assert "delete-asset" not in log
        assert PRIVATE_REPO in log
        assert LEGACY_REPO in log
        _assert_clean_output(both)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        legacy_fail = _run(tmp, token=TOKEN, mode="legacy-unreadable")
        assert legacy_fail.returncode != 0
        assert "legacy release unreadable" in legacy_fail.stdout
        _assert_clean_output(legacy_fail)

    print("test_fetch_live_shards: ok")


if __name__ == "__main__":
    main()
