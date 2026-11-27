# small-file-compaction

A streaming job that writes one Parquet file per micro-batch soon leaves thousands of tiny files, and every
query pays for opening each one. This repo simulates that, compacts closed partitions into large files
(optionally sorted), measures the effect with DuckDB, and shows why the **swap** step is the hard part:
a crash at the wrong moment makes some readers count rows twice.

## Setup

- **Landing** (`land.py`): 24 hour partitions, each with 120 files of 800 rows (one every 30 s). That's
  2,880 files and 2.3M usage events.
- **Manifest** (`manifest.py`): a `_manifest.json` listing the live files per partition. Writers change it
  with one atomic `os.replace`.
- **Compactor** (`compactor.py`), one partition at a time:
  1. Only partitions behind the **watermark** are touched, so the streaming job can keep writing to the
     current hour.
  2. Any file the manifest doesn't list is an orphan from an earlier crashed run, and gets removed.
  3. Live files are read, optionally sorted, and written as large zstd files with fixed row-group sizes.
  4. The manifest is switched to the new files, and only then are the old files deleted.
  5. A `_COMPACTED` marker makes a rerun a no-op.

## Results (`PYTHONPATH=src python -m compact`, DuckDB with 2 threads, median ms)

| Layout | Files | Size | Row groups read for one subscriber | Daily totals | One subscriber's day | One hour, one site |
|---|---|---|---|---|---|---|
| small files as landed | 2,880 | 67.9 MB | 2,880 / 2,880 | 236.3 | 279.9 | 35.3 |
| compacted | 24 | 33.2 MB | 120 / 120 | 17.3 | 14.2 | 1.7 |
| compacted, sorted by `sub_id` | 24 | 36.0 MB | **24 / 120** | 15.7 | **6.2** | 1.8 |

- **Fewer files is the big win: 14–20× faster queries** (daily totals 236.3 → 17.3 ms, one subscriber
  279.9 → 14.2 ms), and storage halves, because every small file repeats its own footer, schema and
  dictionaries. Compacting a whole day took about 1.5 s. Timings move by ±20% between runs; the ratios hold.
- **Sorting is what makes filters cheap.** Unsorted, every row group spans nearly all subscriber IDs, so
  min/max statistics can't skip anything. Sorted by `sub_id`, a lookup needs one row group per partition
  (24 of 120), and the query more than halves again (14.2 → 6.2 ms). The cost is 8% more storage, since sorting by ID
  breaks up runs that compressed well. Sort by the column people filter on most.

## The swap problem

Compaction writes its new files and then crashes **before** switching the manifest and deleting the old
files:

| Reader | Rows it counts (truth: 50,000) |
|---|---|
| lists the directory (`hour=*/*.parquet`) | **75,000**: hour 0 is counted twice |
| follows the manifest | 50,000 |

A directory listing can't be swapped atomically. If you delete first, readers miss data for a moment. If you
write first, they double-count it, and a crash can leave the double-counting in place. The manifest reader
stays correct because the switch is a single file replace. Rerunning the compactor finds the orphaned file,
removes it, and finishes the job, after which both readers agree.

This is the core idea behind table formats like Iceberg and Delta: readers trust a metadata file that
lists the table's files, not whatever happens to be in the directory.

## Run

```bash
pip install -r requirements.txt
PYTHONPATH=src python -m compact      # ~15 s
pytest -q
```
