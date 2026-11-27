"""Query cost before and after compaction, and what readers see if compaction crashes halfway."""
from __future__ import annotations

import shutil
import statistics
import tempfile
import time
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from compact.compactor import compact, compact_partition, partition_stats
from compact.land import land
from compact.manifest import Manifest

QUERIES = {
    "daily total by event type": "SELECT event_type, sum(mb) FROM read_parquet({src}) GROUP BY 1",
    "one subscriber's day": "SELECT count(*), sum(mb) FROM read_parquet({src}) WHERE sub_id = 4242",
    "one hour, one site": "SELECT count(*) FROM read_parquet({src}) WHERE hour = 5 AND site_id = 17",
}


def _src(root: Path) -> str:
    return f"'{root}/hour=*/*.parquet', hive_partitioning = true"


def time_queries(root: Path, runs: int = 5) -> dict:
    con = duckdb.connect()
    con.execute("SET threads = 2")
    out = {}
    for name, q in QUERIES.items():
        sql = q.format(src=_src(root))
        con.execute(sql).fetchall()
        t = []
        for _ in range(runs):
            s = time.perf_counter()
            con.execute(sql).fetchall()
            t.append(time.perf_counter() - s)
        out[name] = round(statistics.median(t) * 1000, 1)
    return out


def row_groups_needed(root: Path, sub_id: int = 4242) -> tuple[int, int]:
    """Row groups whose min/max on sub_id could contain the value, out of all row groups."""
    need = total = 0
    for f in sorted(root.glob("hour=*/*.parquet")):
        md = pq.ParquetFile(f).metadata
        col = md.schema.names.index("sub_id")
        for i in range(md.num_row_groups):
            st = md.row_group(i).column(col).statistics
            total += 1
            need += st is None or (st.min <= sub_id <= st.max)
    return need, total


def layout(root: Path) -> dict:
    files = list(root.glob("hour=*/*.parquet"))
    return {"files": len(files), "mb": round(sum(f.stat().st_size for f in files) / 1e6, 1)}


def run(hours: int = 24, batches: int = 120, rows: int = 800) -> list[dict]:
    base = Path(tempfile.mkdtemp())
    land(base / "raw", hours, batches, rows)
    results = []
    for label, sort_by in [("small files as landed", None), ("compacted", "none"), ("compacted, sorted by sub_id", "sub_id")]:
        root = base / label.replace(" ", "_").replace(",", "")
        shutil.copytree(base / "raw", root)
        t_compact = None
        if sort_by:
            t = time.perf_counter()
            compact(root, watermark_hour=hours, sort_by=None if sort_by == "none" else sort_by,
                    row_group_rows=20_000)
            t_compact = round(time.perf_counter() - t, 2)
        need, total = row_groups_needed(root)
        results.append({"layout": label, **layout(root), "compaction_s": t_compact,
                        "row_groups_for_one_sub": f"{need}/{total}", **time_queries(root)})
    shutil.rmtree(base)
    return results


def crash_halfway() -> dict:
    """Compaction writes its new files, then dies before switching the manifest and deleting old files."""
    root = Path(tempfile.mkdtemp())
    land(root, hours=2, batches_per_hour=50, rows_per_batch=500)
    true_rows = 2 * 50 * 500
    try:
        compact_partition(root / "hour=00", crash_before_swap=True)
    except RuntimeError:
        pass
    con = duckdb.connect()
    listing = con.execute(f"SELECT count(*) FROM read_parquet({_src(root)})").fetchall()[0][0]
    files = Manifest(root).files()
    via_manifest = con.execute(f"SELECT count(*) FROM read_parquet({files})").fetchall()[0][0]
    rerun = compact_partition(root / "hour=00")  # re-running removes the orphans, then compacts
    after = con.execute(f"SELECT count(*) FROM read_parquet({Manifest(root).files()})").fetchall()[0][0]
    listing_after = con.execute(f"SELECT count(*) FROM read_parquet({_src(root)})").fetchall()[0][0]
    shutil.rmtree(root)
    return {"true_rows": true_rows, "directory_listing_reader": listing, "manifest_reader": via_manifest,
            "rerun": rerun, "after_rerun_manifest": after, "after_rerun_listing": listing_after}
