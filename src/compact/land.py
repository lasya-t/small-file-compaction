"""Simulate a streaming job that lands one small Parquet file per micro-batch, per hour partition."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def micro_batch(rng, rows: int, hour: int, batch: int) -> pa.Table:
    n_subs = 200_000
    return pa.table({
        "event_id": np.arange(rows, dtype=np.int64) + (hour * 1_000_000 + batch * 10_000),
        "sub_id": rng.integers(0, n_subs, rows).astype(np.int32),
        "site_id": rng.integers(0, 3_000, rows).astype(np.int32),
        "event_type": rng.choice(["data", "call", "sms"], rows),
        "mb": np.round(rng.exponential(30, rows), 2),
        "ts": (np.int64(1_735_689_600 + hour * 3600) + rng.integers(0, 3600, rows)).astype("datetime64[s]"),
    })


def land(root: str | Path, hours: int = 24, batches_per_hour: int = 120, rows_per_batch: int = 800,
         seed: int = 0) -> dict:
    """One file every 30 seconds, for each hour: the small-files problem in miniature."""
    from compact.manifest import Manifest
    rng = np.random.default_rng(seed)
    root = Path(root)
    manifest = Manifest(root)
    n = 0
    for h in range(hours):
        part = root / f"hour={h:02d}"
        part.mkdir(parents=True, exist_ok=True)
        files = []
        for b in range(batches_per_hour):
            f = part / f"part-{b:05d}.parquet"
            pq.write_table(micro_batch(rng, rows_per_batch, h, b), f)
            files.append(f.relative_to(root).as_posix())
            n += 1
        manifest.add(part.name, files)
    return {"files": n, "rows": n * rows_per_batch}
