"""Snapshot bootstrap — seed bronze with the full current state as CDC 'r' (read) events.

This is what Debezium's initial-snapshot phase does: every existing row is emitted into
the SAME bronze change-log as a synthetic 'r' event (op='r', before=null, after=<row>),
stamped with the snapshot's LSN. Streaming c/u/d events then follow at HIGHER lsns.

Why this is elegant: silver already reduces newest-per-key-by-lsn. Snapshot 'r' events
carry the boundary lsn (higher than all pre-snapshot changes), so they win over older
change events; any change after the snapshot has a higher lsn and wins over the 'r'.
The snapshot<->stream boundary falls out of lsn ordering — no separate guard needed.

The one hard requirement: the row DATA and the boundary LSN must come from the SAME
point-in-time, or the boundary is fuzzy. So we read both inside ONE frozen-snapshot
transaction. Money stays exact: psycopg Decimal -> JSON string -> silver casts to decimal.

GENERALIZED (Step 5): works for ANY table. The column list is fetched from Postgres'
catalog at runtime (no hardcoded COLUMNS), and each table's snapshot lands in its OWN
bronze subfolder — matching where the CDC consumer writes, so silver reads one uniform
per-table log.

Run: .venv/bin/python src/snapshot_source.py <table>
     .venv/bin/python src/snapshot_source.py customers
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
CDC_BRONZE = ROOT / "data" / "cdc_bronze"          # base dir; each table gets its own subfolder

# Must match the CDC consumer's bronze schema so silver reads one uniform log.
SCHEMA = pa.schema([
    ("op",           pa.string()),
    ("lsn",          pa.string()),
    ("before",       pa.string()),
    ("after",        pa.string()),
    ("_ingested_at", pa.timestamp("us")),
])


# ── GAP — fetch a table's column names from Postgres' catalog, in a STABLE order. ──
#   No more hardcoded COLUMNS. Query `information_schema.columns` for `table` and return
#   its column_name values as a list of strings. Order them deterministically (recall the
#   ordinal_position discussion — undefined order is the thing we don't want to depend on).
#   The `%s` placeholder is filled from the (table,) tuple; each fetched row is (name,).
def fetch_columns(conn, table: str) -> list[str]:
    sql = "SELECT column_name FROM information_schema.columns WHERE table_name = %s ORDER BY ordinal_position"  # <-- fill the catalog query
    rows = conn.execute(sql, (table,)).fetchall()
    return [r[0] for r in rows]


def bootstrap(table: str) -> None:
    with psycopg.connect(DSN) as conn:
        # Make this ONE consistent snapshot: freeze a single MVCC snapshot for the whole
        # txn so the boundary LSN and the SELECT see the exact same point-in-time.
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")

        columns = fetch_columns(conn, table)             # dynamic schema (the GAP)
        if not columns:
            sys.exit(f"error: table '{table}' has no columns (does it exist?)")

        # Capture the boundary LSN inside this same frozen transaction.
        boundary_lsn = conn.execute("SELECT pg_current_wal_lsn()").fetchone()[0]

        cols = ", ".join(columns)
        # ORDER BY 1 = first selected column (the PK). Not needed for correctness — all rows
        # share boundary_lsn and silver dedups by key — but keeps output reproducible.
        rows = conn.execute(f"SELECT {cols} FROM {table} ORDER BY 1").fetchall()

    # Each current row -> a synthetic 'r' event stamped with the boundary lsn.
    # Stringify EVERY value so the 'r' events' JSON matches the change-event shape (all
    # strings), which silver's ROW_SCHEMA expects. A mixed number/string shape would make
    # Spark's from_json silently null those fields. Same source, same contract.
    now = datetime.now()
    records = []
    for r in rows:
        row = {c: (None if v is None else str(v)) for c, v in zip(columns, r)}
        records.append({
            "op": "r",
            "lsn": boundary_lsn,
            "before": None,
            "after": json.dumps(row),
            "_ingested_at": now,
        })

    out_dir = CDC_BRONZE / table                         # per-table folder (matches CDC consumer)
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"snapshot_{now.strftime('%Y%m%d_%H%M%S')}.parquet"
    pq.write_table(pa.Table.from_pylist(records, schema=SCHEMA), out)
    print(f"snapshot[{table}]: {len(records):,} 'r' events @ boundary_lsn={boundary_lsn}")
    print(f"  -> {out}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: python src/snapshot_source.py <table>   e.g. customers")
    bootstrap(sys.argv[1])
