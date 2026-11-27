from pathlib import Path

import duckdb
import pytest

from compact.bench import crash_halfway, row_groups_needed
from compact.compactor import compact, compact_partition
from compact.land import land
from compact.manifest import Manifest


def rows(root: Path) -> int:
    return duckdb.sql(f"SELECT count(*) FROM read_parquet({Manifest(root).files()})").fetchall()[0][0]


@pytest.fixture
def landed(tmp_path):
    land(tmp_path, hours=3, batches_per_hour=20, rows_per_batch=300)
    return tmp_path


def test_compaction_keeps_every_row_and_shrinks_file_count(landed):
    before = rows(landed)
    out = compact(landed, watermark_hour=3)
    assert rows(landed) == before == 3 * 20 * 300
    assert all(o["to_files"] == 1 for o in out)
    assert len(list(landed.glob("hour=*/*.parquet"))) == 3


def test_open_partitions_are_left_alone(landed):
    compact(landed, watermark_hour=2)
    assert len(list((landed / "hour=02").glob("*.parquet"))) == 20


def test_rerun_is_a_no_op(landed):
    compact(landed, watermark_hour=3)
    assert all("skipped" in o for o in compact(landed, watermark_hour=3))


def test_sorted_compaction_lets_readers_skip_row_groups(landed):
    compact(landed, watermark_hour=3, sort_by="sub_id", row_group_rows=1000)
    need, total = row_groups_needed(landed)
    assert need <= 3 and total >= 18


def test_crash_duplicates_rows_for_listing_readers_only():
    r = crash_halfway()
    assert r["directory_listing_reader"] > r["true_rows"]
    assert r["manifest_reader"] == r["after_rerun_manifest"] == r["after_rerun_listing"] == r["true_rows"]
    assert r["rerun"]["orphans_removed"] == 1


def test_crashed_partition_recovers_on_rerun(landed):
    with pytest.raises(RuntimeError):
        compact_partition(landed / "hour=00", crash_before_swap=True)
    assert rows(landed) == 3 * 20 * 300
    compact_partition(landed / "hour=00")
    assert rows(landed) == 3 * 20 * 300
