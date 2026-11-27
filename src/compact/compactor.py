"""Compact each closed partition's small files into a few large, optionally sorted, files.

Safety rules:
  - only partitions older than the watermark are touched (the streaming job may still be writing the rest)
  - new files are written first, then the manifest is switched to them in one atomic replace, and only then
    are the old files deleted. A reader that follows the manifest sees the old files or the new ones, never
    both and never neither. A reader that just lists the directory has no such guarantee (see bench).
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
                      row_group_rows: int = 100_000, crash_before_swap: bool = False) -> dict:
    from compact.manifest import Manifest
    manifest = Manifest(part.parent)
    marker = part / "_COMPACTED"
    if marker.exists():
        return {"partition": part.name, "skipped": "already compacted"}
    # files left by a run that crashed before switching the manifest: nobody reads them, so remove them.
    # Safe only because this partition is closed (behind the watermark) and nothing else writes here.
    live = {part.parent / f for f in manifest.load().get(part.name, [])}
    orphans = [f for f in part.glob("*.parquet") if f not in live]
    for f in orphans:
        f.unlink()
    old = sorted(live)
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
    if crash_before_swap:
        raise RuntimeError("simulated crash: new files written, manifest not switched, old files not deleted")
    manifest.swap(part.name, [f.relative_to(part.parent).as_posix() for f in new])
    for f in old:  # only once the manifest no longer points at them
        f.unlink()
    marker.write_text(json.dumps({"from_files": len(old), "to_files": len(new), "rows": table.num_rows,
                                  "sorted_by": sort_by}))
    return {"partition": part.name, "from_files": len(old), "to_files": len(new), "orphans_removed": len(orphans)}


def compact(root: str | Path, watermark_hour: int, **kw) -> list[dict]:
    """Compact every hour partition strictly before `watermark_hour`."""
    out = []
    for part in sorted(Path(root).glob("hour=*")):
        if int(part.name.split("=")[1]) < watermark_hour:
            out.append(compact_partition(part, **kw))
    return out
