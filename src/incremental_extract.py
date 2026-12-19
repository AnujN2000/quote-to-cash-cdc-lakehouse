"""Step 3 — incremental extract via an `updated_at` watermark.

The Step 2 snapshot re-read all 50k rows every run. Here we read only what changed
since last time. That single WHERE clause is the whole idea — but it forces three new
concerns that did not exist for a stateless snapshot:

  1. STATE. We must remember the high-water mark between runs (data/_watermark.json).
     A stateless snapshot could not be wrong; a watermark can. Guard it carefully.
  2. THE BOUNDARY. We compare with `>=`, not `>`. `>` silently drops rows that share
     the boundary timestamp but commit just after our read (we proved this). `>=`
     re-reads the boundary instead — a duplicate, which is recoverable; `>` loses data,
     which is not. `>=` + dedup downstream = at-least-once + idempotent = exactly-once.
  3. ORDER OF OPERATIONS. Write the data FIRST, advance the watermark SECOND. If we
     crash in between, the next run re-reads from the old watermark (at-least-once) and
     the dedup absorbs the overlap. Advancing the watermark first would mean a crash
     loses everything in that batch — the classic incremental-pipeline data-loss bug.

Money stays exact end-to-end (Step 2's lesson): psycopg returns Decimal, we write it as
Parquet decimal128(10,2), never touching float.

Usage:
    .venv/bin/python src/incremental_extract.py          # run one incremental extract
    .venv/bin/python src/incremental_extract.py show     # print history + current state
"""
import json
import sys
from datetime import datetime
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

DSN = "host=localhost port=5432 dbname=shop user=postgres password=postgres"

ROOT = Path(__file__).resolve().parent.parent
BRONZE_DIR = ROOT / "data" / "bronze"          # append-only history: one Parquet per run
WATERMARK_FILE = ROOT / "data" / "_watermark.json"

# Explicit schema so the types never drift and money stays decimal, not float.
COLUMNS = ["order_id", "customer_id", "amount", "status", "order_ts", "updated_at"]
SCHEMA = pa.schema([
    ("order_id",    pa.int64()),
    ("customer_id", pa.int64()),
    ("amount",      pa.decimal128(10, 2)),      # base-10 money, never float
    ("status",      pa.string()),
    ("order_ts",    pa.timestamp("us")),
    ("updated_at",  pa.timestamp("us")),
])


# ── watermark state ──────────────────────────────────────────────────────────
def load_watermark() -> datetime | None:
    """The pipeline's memory. None on the very first run => full extract."""
    if not WATERMARK_FILE.exists():
        return None
    return datetime.fromisoformat(json.loads(WATERMARK_FILE.read_text())["watermark"])


def save_watermark(ts: datetime) -> None:
    WATERMARK_FILE.write_text(json.dumps({"table": "orders", "watermark": ts.isoformat()}))


# ── extract ──────────────────────────────────────────────────────────────────
def extract(watermark: datetime | None) -> list[tuple]:
    """Read only rows at/after the watermark. First run (watermark None) reads all.

    ORDER BY updated_at so the last row carries the batch's max — the next watermark.
    The `>=` (not `>`) is the boundary-safety decision proven earlier.
    """
    cols = ", ".join(COLUMNS)
    with psycopg.connect(DSN) as conn:
        if watermark is None:
            sql, params = f"SELECT {cols} FROM orders ORDER BY updated_at", ()
        else:
            sql = f"SELECT {cols} FROM orders WHERE updated_at >= %s ORDER BY updated_at"
            params = (watermark,)
        return conn.execute(sql, params).fetchall()


def write_batch(rows: list[tuple], run_id: str) -> Path:
    """Append this batch as a new Parquet file. Bronze is history: we never overwrite,
    so every version of every order is preserved (this is what makes it CDC-shaped)."""
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    records = [dict(zip(COLUMNS, r)) for r in rows]      # Decimal + datetime preserved
    table = pa.Table.from_pylist(records, schema=SCHEMA)
    out = BRONZE_DIR / f"orders_{run_id}.parquet"
    pq.write_table(table, out)
    return out


def run_extract() -> None:
    watermark = load_watermark()
    rows = extract(watermark)
    kind = "FULL" if watermark is None else f"INCREMENTAL (updated_at >= {watermark})"
    print(f"{kind}: extracted {len(rows):,} rows")

    if not rows:
        print("  nothing changed since last run — no file written, watermark unchanged")
        return

    run_id = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    out = write_batch(rows, run_id)                       # 1) data first
    new_watermark = max(r[COLUMNS.index("updated_at")] for r in rows)
    save_watermark(new_watermark)                        # 2) watermark second
    print(f"  wrote {out.name}  |  watermark advanced -> {new_watermark}")


# ── read side: history vs derived current state ──────────────────────────────
def show() -> None:
    """Bronze holds every version (append-only history). 'Current state' is DERIVED:
    keep the row with the max updated_at per order_id. This is the dedup that makes the
    `>=` re-reads harmless — the idempotent half of exactly-once."""
    files = sorted(BRONZE_DIR.glob("orders_*.parquet"))
    if not files:
        print("no bronze files yet")
        return
    table = pa.concat_tables([pq.read_table(f) for f in files])
    total = table.num_rows

    # current state: max updated_at per order_id  (done in Python to stay Decimal-exact)
    latest: dict[int, tuple] = {}
    oid_i, ts_i = COLUMNS.index("order_id"), COLUMNS.index("updated_at")
    for rec in table.to_pylist():
        row = tuple(rec[c] for c in COLUMNS)
        oid = row[oid_i]
        if oid not in latest or row[ts_i] > latest[oid][ts_i]:
            latest[oid] = row

    dupes = total - len(latest)
    print(f"bronze history:  {total:,} row-versions across {len(files)} file(s)")
    print(f"current state:   {len(latest):,} distinct orders  ({dupes:,} superseded versions collapsed)")


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "show":
        show()
    else:
        run_extract()


if __name__ == "__main__":
    main()
