"""python -m compact"""
import pandas as pd

from compact.bench import crash_halfway, run

pd.set_option("display.width", 180)


def main() -> None:
    print("== 24 hour partitions x 120 micro-batch files x 800 rows (2.3M rows); DuckDB, 2 threads, ms")
    print(pd.DataFrame(run()).to_string(index=False))
    print("\n== compaction crashes after writing its new files, before switching the manifest")
    print(crash_halfway())


if __name__ == "__main__":
    main()
