"""Inspect the full bronze version-history of a single order, oldest to newest.
Usage:  .venv/bin/python src/show_order.py 40
"""
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

BRONZE = Path(__file__).resolve().parent.parent / "data" / "bronze"


def main() -> None:
    oid = int(sys.argv[1])
    files = sorted(BRONZE.glob("orders_*.parquet"))
    table = pa.concat_tables([pq.read_table(f) for f in files])
    rows = [r for r in table.to_pylist() if r["order_id"] == oid]
    rows.sort(key=lambda r: r["updated_at"])
    print(f"bronze has {len(rows)} version(s) of order {oid}:")
    for r in rows:
        print(f"  status={r['status']:<10} amount={r['amount']}  updated_at={r['updated_at']}")


if __name__ == "__main__":
    main()
