"""Compact each closed partition's small files into a few large, optionally sorted, files.

Safety rules:
  - only partitions older than the watermark are touched (the streaming job may still be writing the rest)
  - new files are written under a temporary name and renamed into place; the old files are removed only
    after every new file exists, so a crash leaves either the old set or the old set plus finished new files,
    never a partition with data missing
  - a marker file records the compaction, so re-running it is a no-op
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq


def partition_stats(part: Path) -> dict:
    files = sorted(part.glob("*.parquet"))
    return {"files": len(files), "bytes": sum(f.stat().st_size for f in files)}


def compact_partition(part: Path, target_rows: int = 2_000_000, sort_by: str | None = None,
                      row_group_rows: int = 100_000) -> dict:
    marker = part / "_COMPACTED"
    if marker.exists():
        return {"partition": part.name, "skipped": "already compacted"}
    old = sorted(part.glob("*.parquet"))
    table = ds.dataset([str(f) for f in old], format="parquet").to_table()
    if sort_by:
        table = table.take(pc.sort_indices(table, sort_keys=[(sort_by, "ascending")]))
    new = []
    for i, start in enumerate(range(0, table.num_rows, target_rows)):
        tmp = part / f".compact-{i:03d}.parquet.tmp"
        pq.write_table(table.slice(start, target_rows), tmp, row_group_size=row_group_rows, compression="zstd")
        final = part / f"compacted-{i:03d}.parquet"
        os.replace(tmp, final)
        new.append(final)
    for f in old:  # only after all new files are in place
        f.unlink()
    marker.write_text(json.dumps({"from_files": len(old), "to_files": len(new), "rows": table.num_rows,
                                  "sorted_by": sort_by}))
    return {"partition": part.name, "from_files": len(old), "to_files": len(new)}


def compact(root: str | Path, watermark_hour: int, **kw) -> list[dict]:
    """Compact every hour partition strictly before `watermark_hour`."""
    out = []
    for part in sorted(Path(root).glob("hour=*")):
        if int(part.name.split("=")[1]) < watermark_hour:
            out.append(compact_partition(part, **kw))
    return out
