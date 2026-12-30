#!/usr/bin/env python3
"""Live shard download fails closed and never talks to the network."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "fetch_live_shards.py"
sys.path.insert(0, str(ROOT / "scripts"))
from fetch_live_shards import FetchError, assemble_shards  # noqa: E402

PRIVATE_REPO = "mikelee1991-del/FishScraper"
LEGACY_REPO = "mikelee1991-del/aisstream-collector"
TOKEN = "test-private-read-token-value"
LEGACY_TOKEN = "test-legacy-actions-token"
POSITION_MARKERS = ("33.8", "33.84", "-118.3", "latitude", "longitude")


def _parquet_bytes(tag: str) -> bytes:
    table = pa.table({"n": [1], "tag": [tag]})
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    return sink.getvalue().to_pybytes()


FAKE_GH = r'''#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

log = Path(os.environ["GH_FAKE_LOG"])
prev = log.read_text() if log.exists() else ""
log.write_text(prev + " ".join(sys.argv[1:]) + "\n")

args = sys.argv[1:]
if "delete-asset" in args:
    sys.stderr.write("delete-asset is forbidden in tests\n")
    sys.exit(2)

store = Path(os.environ["GH_FAKE_STORE"])
mode = os.environ.get("GH_FAKE_MODE", "ok")
state_path = Path(os.environ["GH_FAKE_STATE"])
state = json.loads(state_path.read_text()) if state_path.exists() else {"views": 0, "downloads": 0}

repo = ""
patterns = []
dest = ""
i = 0
while i < len(args):
    if args[i] in ("-R", "--repo") and i + 1 < len(args):
        repo = args[i + 1]
        i += 2
        continue
    if args[i] in ("-p", "--pattern") and i + 1 < len(args):
        patterns.append(args[i + 1])
        i += 2
        continue
    if args[i] in ("-D", "--dir") and i + 1 < len(args):
        dest = args[i + 1]
        i += 2
        continue
    i += 1

token = os.environ.get("GH_TOKEN", "")
if repo.endswith("/FishScraper") and token != os.environ.get("EXPECT_PRIVATE_TOKEN", ""):
    sys.stderr.write("HTTP 401 bad credentials\n")
    sys.exit(1)
if repo.endswith("/aisstream-collector") and token != os.environ.get("EXPECT_LEGACY_TOKEN", ""):
    sys.stderr.write("HTTP 401 bad credentials\n")
    sys.exit(1)

repo_dir = store / repo.replace("/", "__")
race_name = os.environ.get("GH_FAKE_RACE_ASSET", "live-9-ais_2026-12-29.parquet")

def save_state():
    state_path.write_text(json.dumps(state))

if args[:2] == ["release", "view"]:
    state["views"] = int(state.get("views", 0)) + 1
    save_state()
    if mode == "private-unreadable" and repo.endswith("/FishScraper"):
        sys.stderr.write("HTTP 404 private release missing\n")
        sys.exit(1)
    if mode == "legacy-unreadable" and repo.endswith("/aisstream-collector"):
        sys.stderr.write("HTTP 404 legacy release missing\n")
        sys.exit(1)
    if mode == "bad-token" and repo.endswith("/FishScraper"):
        sys.stderr.write("HTTP 403 permission denied\n")
        sys.exit(1)
    if mode == "first-listing-gap" and repo.endswith("/FishScraper") and state["views"] == 1:
        hidden = repo_dir / race_name
        stash = repo_dir / (".stash-" + race_name)
        if hidden.is_file():
            hidden.rename(stash)
    if mode == "first-listing-gap" and repo.endswith("/FishScraper") and state["views"] >= 2:
        hidden = repo_dir / race_name
        stash = repo_dir / (".stash-" + race_name)
        if stash.is_file() and not hidden.is_file():
            stash.rename(hidden)
    if mode == "vanish-briefly" and repo.endswith("/FishScraper"):
        hidden = repo_dir / race_name
        stash = repo_dir / (".stash-" + race_name)
        if stash.is_file() and not hidden.is_file() and state["views"] >= 3:
            stash.rename(hidden)
    assets = []
    if repo_dir.is_dir():
        for path in sorted(repo_dir.iterdir()):
            if path.is_file() and not path.name.startswith("."):
                assets.append({
                    "name": path.name,
                    "size": path.stat().st_size,
                    "updatedAt": "2026-12-23T00:00:00Z",
                })
    print(json.dumps({"assets": assets}))
    sys.exit(0)

if args[:2] == ["release", "download"]:
    state["downloads"] = int(state.get("downloads", 0)) + 1
    save_state()
    Path(dest).mkdir(parents=True, exist_ok=True)
    names = []
    if repo_dir.is_dir():
        for path in repo_dir.iterdir():
            if not path.is_file():
                continue
            for pattern in patterns:
                if pattern == path.name or (
                    pattern.endswith("*") is False and pattern == path.name
                ):
                    names.append(path.name)
                elif pattern == "live-*.parquet" and path.name.startswith("live-") and path.name.endswith(".parquet"):
                    names.append(path.name)
                elif pattern == "ais_*.parquet" and path.name.startswith("ais_") and path.name.endswith(".parquet"):
                    names.append(path.name)
                elif pattern == "status.json" and path.name == "status.json":
                    names.append(path.name)
    names = sorted(set(names))

    if mode == "partial-private" and repo.endswith("/FishScraper"):
        target = race_name
        if target in names or (len(patterns) == 1 and patterns[0] == target):
            (Path(dest) / target).write_bytes(b"PAR1")
            names = [n for n in names if n != target]

    if mode == "size-change" and repo.endswith("/FishScraper") and state["downloads"] == 1:
        src = repo_dir / race_name
        if src.is_file():
            import pyarrow as pa
            import pyarrow.parquet as pq
            sink = pa.BufferOutputStream()
            pq.write_table(pa.table({"n": [1, 2], "tag": ["private", "grown"]}), sink)
            grown = sink.getvalue().to_pybytes()
            src.write_bytes(grown)
            (Path(dest) / race_name).write_bytes(grown[: max(8, len(grown) - 12)])

    if mode == "vanish-briefly" and repo.endswith("/FishScraper"):
        hidden = repo_dir / race_name
        stash = repo_dir / (".stash-" + race_name)
        if state["downloads"] == 1 and hidden.is_file():
            hidden.rename(stash)

    if mode == "never-returns" and repo.endswith("/FishScraper"):
        hidden = repo_dir / race_name
        if args[:2] == ["release", "download"] and hidden.is_file():
            hidden.unlink()

    wrote = 0
    for name in names:
        src = repo_dir / name
        if not src.is_file():
            continue
        if mode == "size-change" and repo.endswith("/FishScraper") and name == race_name and state["downloads"] == 1:
            continue
        (Path(dest) / name).write_bytes(src.read_bytes())
        wrote += 1
    if wrote == 0 and mode not in {"size-change", "vanish-briefly", "never-returns", "partial-private"}:
        sys.stderr.write("asset missing\n")
        sys.exit(1)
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
    env["GH_FAKE_STATE"] = str(tmp / "gh.state")
    env["GH_FAKE_MODE"] = mode
    env["EXPECT_PRIVATE_TOKEN"] = TOKEN
    env["EXPECT_LEGACY_TOKEN"] = LEGACY_TOKEN
    env["LEGACY_GH_TOKEN"] = LEGACY_TOKEN
    env["GITHUB_TOKEN"] = LEGACY_TOKEN
    env["FETCH_RETRY_ATTEMPTS"] = "5"
    env["FETCH_RETRY_WAIT"] = "0.05"
    env["FETCH_RETRY_WINDOW"] = "0.4"
    env["FETCH_LISTING_GAP"] = "0"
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
        private_files["live-9-ais_2026-12-29.parquet"] = _parquet_bytes("private")
    _write_release(store, PRIVATE_REPO, private_files)
    _write_release(
        store,
        LEGACY_REPO,
        {
            "live-1-ais_2026-08-30.parquet": _parquet_bytes("legacy-a"),
            "live-2-ais_2026-12-23.parquet": _parquet_bytes("legacy-b"),
            "status.json": json.dumps(
                {"status": "ok", "checked_at": "2026-12-23T00:00:00Z", "days": ["2026-12-23"]}
            ).encode(),
        },
    )


def _test_collision() -> None:
    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        legacy = tmp / "legacy"
        private = tmp / "private"
        dest = tmp / "assemble"
        legacy.mkdir()
        private.mkdir()
        dest.mkdir()
        payload = _parquet_bytes("same")
        (legacy / "live-1-ais_2026-12-01.parquet").write_bytes(payload)
        (private / "live-1-ais_2026-12-01.parquet").write_bytes(payload)
        (dest / "live-private-1-ais_2026-12-01.parquet").write_bytes(payload)
        count = assemble_shards([("legacy", legacy), ("private", private)], dest)
        assert count == 2
        names = sorted(p.name for p in dest.glob("*.parquet"))
        assert "live-1-ais_2026-12-01.parquet" in names
        assert "live-private-1-ais_2026-12-01.parquet" in names
        assert any(name.startswith("live-private-") and name != "live-private-1-ais_2026-12-01.parquet" for name in names)
        assert len(names) == 3


def main() -> None:
    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        missing = _run(tmp, token=None)
        assert missing.returncode != 0
        assert "missing token" in missing.stdout
        _assert_clean_output(missing)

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
        denied = _run(tmp, token=TOKEN, mode="bad-token")
        assert denied.returncode != 0
        assert "private release unreadable" in denied.stdout
        _assert_clean_output(denied)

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
        assert empty_private.returncode == 0, empty_private.stderr + empty_private.stdout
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
        log = (tmp / "gh.log").read_text()
        assert "delete-asset" not in log
        _assert_clean_output(both)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        changed = _run(tmp, token=TOKEN, mode="size-change")
        assert changed.returncode == 0, changed.stderr + changed.stdout
        assert "private=1" in changed.stdout
        _assert_clean_output(changed)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        vanished = _run(tmp, token=TOKEN, mode="vanish-briefly")
        assert vanished.returncode == 0, vanished.stderr + vanished.stdout
        assert (tmp / "assemble" / "live-9-ais_2026-12-29.parquet").is_file()
        _assert_clean_output(vanished)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        gone = _run(tmp, token=TOKEN, mode="never-returns")
        assert gone.returncode != 0
        assert "private download incomplete" in gone.stdout
        _assert_clean_output(gone)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        legacy_fail = _run(tmp, token=TOKEN, mode="legacy-unreadable")
        assert legacy_fail.returncode != 0
        assert "legacy release unreadable" in legacy_fail.stdout
        _assert_clean_output(legacy_fail)

    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        _seed_both(tmp / "store")
        gap = _run(tmp, token=TOKEN, mode="first-listing-gap")
        assert gap.returncode == 0, gap.stderr + gap.stdout
        assert (tmp / "assemble" / "live-9-ais_2026-12-29.parquet").is_file()
        _assert_clean_output(gap)

    _test_collision()
    print("test_fetch_live_shards: ok")


if __name__ == "__main__":
    main()
