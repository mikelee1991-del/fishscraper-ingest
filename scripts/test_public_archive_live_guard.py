#!/usr/bin/env python3
"""Public ais-daily-archive must not receive live shards or aisstream days."""

from __future__ import annotations

import sys
import tarfile
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ais_daily_archive import (  # noqa: E402
    archive_contains_live_derived,
    pack_archive,
    public_day_pack_status,
    unpack_archive,
)

ROOT = Path(__file__).resolve().parents[1]


def _day(path: Path, source: str | list[str] | None) -> None:
    if source is None:
        pq.write_table(pa.table({"n": [1]}), path)
        return
    values = source if isinstance(source, list) else [source]
    pq.write_table(pa.table({"ais_source": values, "n": list(range(len(values)))}), path)


def _refuses(ais: Path, out: Path) -> None:
    try:
        pack_archive(ais, out, min_files=0, cadastre_only=True)
    except SystemExit:
        return
    raise AssertionError("pack should refuse")


def main() -> None:
    cadastre = (ROOT / ".github/workflows/cadastre-extract.yml").read_text()
    ingest = (ROOT / ".github/workflows/aisstream-ingest.yml").read_text()
    fish = (ROOT / ".github/workflows/fish-reports.yml").read_text()

    assert "--cadastre-only" in cadastre
    assert "assert-public-archive" in cadastre
    assert "live-*.parquet" not in cadastre
    assert "fetch_live_shards.py" not in cadastre
    assert "gh release download" in cadastre
    assert "aisstream-live" not in cadastre.split("gh release download", 1)[1]
    assert "gh release upload" in cadastre
    assert "ais_live" not in cadastre

    assert "gh release upload" not in ingest
    assert "gh release create" not in ingest
    assert "delete-asset" not in ingest
    assert "actions/upload-artifact" not in ingest
    assert "actions/cache" not in ingest
    assert "ais-daily-archive" not in fish
    assert "ais_daily" not in fish
    assert "live-*.parquet" not in fish

    with tempfile.TemporaryDirectory() as tmp:
        tmp_p = Path(tmp)
        ais = tmp_p / "ais_daily"
        ais.mkdir()
        _day(ais / "ais_2015-01-01.parquet", "cadastre")
        _day(ais / "ais_2015-01-02.parquet", None)
        _day(ais / "ais_2015-01-03.parquet", ["", ""])
        out = tmp_p / "ais_daily.tar.zst"
        meta = pack_archive(ais, out, min_files=3, cadastre_only=True)
        assert meta["n_files"] == 3
        assert archive_contains_live_derived(out) is False
        dest = tmp_p / "unpacked"
        unpack_archive(out, dest)
        names = sorted(p.name for p in (dest / "ais_daily").glob("*.parquet"))
        assert names == [
            "ais_2015-01-01.parquet",
            "ais_2015-01-02.parquet",
            "ais_2015-01-03.parquet",
        ]

        bad = tmp_p / "bad"
        bad.mkdir()
        _day(bad / "ais_2015-01-01.parquet", "cadastre")
        (bad / "ais_2015-01-02.parquet").write_bytes(b"not-a-real-parquet")
        assert public_day_pack_status(bad / "ais_2015-01-02.parquet") == "unreadable"
        _refuses(bad, tmp_p / "unreadable.tar.zst")

        live_day = tmp_p / "live-day"
        live_day.mkdir()
        _day(live_day / "ais_2015-01-01.parquet", "cadastre")
        _day(live_day / "ais_2026-12-01.parquet", "aisstream")
        live_out = tmp_p / "aisstream.tar.zst"
        live_meta = pack_archive(live_day, live_out, min_files=1, cadastre_only=True)
        assert live_meta["n_files"] == 1
        assert (live_day / "ais_2026-12-01.parquet").is_file()
        assert archive_contains_live_derived(live_out) is False

        mixed = tmp_p / "mixed"
        mixed.mkdir()
        _day(mixed / "ais_2015-01-01.parquet", "cadastre")
        _day(mixed / "ais_2026-12-02.parquet", ["aisstream", "cadastre"])
        mixed_out = tmp_p / "mixed.tar.zst"
        mixed_meta = pack_archive(mixed, mixed_out, min_files=1, cadastre_only=True)
        assert mixed_meta["n_files"] == 1
        assert (mixed / "ais_2026-12-02.parquet").is_file()
        assert public_day_pack_status(mixed / "ais_2026-12-02.parquet") == "omit_mixed"

        other = tmp_p / "other"
        other.mkdir()
        _day(other / "ais_2015-01-01.parquet", "cadastre")
        _day(other / "ais_2026-12-03.parquet", "partner")
        other_out = tmp_p / "other.tar.zst"
        other_meta = pack_archive(other, other_out, min_files=1, cadastre_only=True)
        assert other_meta["n_files"] == 1
        assert (other / "ais_2026-12-03.parquet").is_file()

        live = ais / "live-1-ais_2026-12-03.parquet"
        live.write_bytes(_day_bytes())
        try:
            pack_archive(ais, tmp_p / "blocked.tar.zst", min_files=0, cadastre_only=True)
        except SystemExit as exc:
            assert "live shard" in str(exc)
        else:
            raise AssertionError("pack must refuse live shards")

        poisoned = tmp_p / "poisoned.tar.gz"
        with tarfile.open(poisoned, "w:gz") as tar:
            tar.add(ais / "ais_2015-01-01.parquet", arcname="ais_daily/ais_2015-01-01.parquet")
            tar.add(live, arcname="ais_daily/live-1-ais_2026-12-03.parquet")
        try:
            unpack_archive(poisoned, tmp_p / "poison-out")
        except SystemExit as exc:
            assert "live shards" in str(exc)
        else:
            raise AssertionError("unpack must refuse live shards")
        assert archive_contains_live_derived(poisoned) is True

    print("test_public_archive_live_guard: ok")


def _day_bytes() -> bytes:
    table = pa.table({"n": [1]})
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    return sink.getvalue().to_pybytes()


if __name__ == "__main__":
    main()
