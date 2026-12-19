"""Step 4b — CDC consumer: read the orders change stream, land it in CDC-shaped bronze.

Unlike Step 3's bronze (a SNAPSHOT of current rows), this bronze is a LOG of changes:
one row per insert/update/delete, with before/after images and the commit LSN. Deletes
and intermediate states are preserved — the two things watermarking could not do.

Run:  .venv/bin/python src/cdc_consumer.py
Stop: Ctrl-C
"""
import json
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

DSN = "host=localhost port=5432 dbname=shop user=postgres password=postgres"
SLOT = "cdc_orders"                       # ONE slot decodes the whole DB (all tables)
ROOT = Path(__file__).resolve().parent.parent
CDC_BRONZE = ROOT / "data" / "cdc_bronze" # base dir; each table gets its own subfolder
POLL_SECONDS = 2

# CDC bronze schema: a change LOG, not a snapshot.
SCHEMA = pa.schema([
    ("op",           pa.string()),        # 'I' insert | 'U' update | 'D' delete
    ("lsn",          pa.string()),        # commit position — the ordering key
    ("before",       pa.string()),        # JSON of the old row (null for insert)
    ("after",        pa.string()),        # JSON of the new row (null for delete)
    ("_ingested_at", pa.timestamp("us")),
])

# ── GIVEN: parse one test_decoding line into (kind, before_dict, after_dict). ──
# Plumbing, not the lesson. Returns None for BEGIN/COMMIT lines.
_COL = re.compile(r"(\w+)\[[^\]]+\]:('(?:[^']|'')*'|\S+)")

def _cols(segment: str) -> dict:
    out = {}
    for name, val in _COL.findall(segment):
        if val.startswith("'") and val.endswith("'"):
            val = val[1:-1].replace("''", "'")
        out[name] = val
    return out

def parse_change(text: str):
    """-> (table, kind, before, after), kind in {'insert','update','delete'}, or None.

    A test_decoding line looks like:  'table public.orders: INSERT: order_id[bigint]:1 ...'
    The header before the first ': ' carries the table; the body carries the op + columns.
    """
    if not text.startswith("table "):
        return None                       # BEGIN / COMMIT
    header, body = text.split(": ", 1)    # 'table public.orders'  ,  'INSERT: ...'

    # ── GAP 4 — pull the bare table name out of the header. ────────────────────
    #   header is 'table public.orders'. We want just 'orders' (drop 'table ' and the
    #   'public.' schema prefix). So the consumer can route each event to its own folder.
    table = header.split(".")[-1]      # 'table public.orders' -> 'orders' (drop schema prefix)
    if table.startswith("_"):
        return None                    # internal bookkeeping (e.g. _gen_counters), not business data

    if body.startswith("INSERT:"):
        return (table, "insert", None, _cols(body[len("INSERT:"):]))
    if body.startswith("DELETE:"):
        return (table, "delete", _cols(body[len("DELETE:"):]), None)
    if body.startswith("UPDATE:"):
        if "new-tuple:" in body:       # REPLICA IDENTITY FULL: before + after image
            old, new = body.split("new-tuple:", 1)
            old = old.replace("UPDATE:", "").replace("old-key:", "")
            return (table, "update", _cols(old), _cols(new))
        # not FULL: only the new values, no before-image
        return (table, "update", None, _cols(body[len("UPDATE:"):]))
    return None


# ── GIVEN: write a batch of CDC records for ONE table to its own bronze subfolder. ──
def write_bronze(records: list[dict], table: str) -> Path:
    out_dir = CDC_BRONZE / table
    out_dir.mkdir(parents=True, exist_ok=True)
    tbl = pa.Table.from_pylist(records, schema=SCHEMA)
    out = out_dir / f"cdc_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}.parquet"
    pq.write_table(tbl, out)
    return out


# ════════════════════════════════════════════════════════════════════════════
# GAP 1 — read the change stream WITHOUT consuming it.
#   We must not advance the bookmark until the data is safely in bronze (the same
#   "data first, bookmark second" rule as the Step 3 watermark). One slot function
#   READS-and-advances; the other READS-only. Use the read-only one here.
#   Return the raw rows: a list of (lsn, data) tuples.
def read_changes(conn) -> list[tuple]:
    sql = "SELECT lsn, data FROM pg_logical_slot_peek_changes('%s', NULL, NULL)" % SLOT   # <-- fill the function name
    return conn.execute(sql).fetchall()


# GAP 2 — turn one parsed change into a CDC bronze record matching SCHEMA.
#   kind is 'insert' | 'update' | 'delete'. Decide:
#     - op letter for each kind
#     - which of before/after is None for each kind (think back to old-key/new-tuple)
#     - store before/after as JSON strings (json.dumps(dict) — or None)
def to_record(kind: str, before: dict | None, after: dict | None, lsn: str) -> dict:
    op = {"insert": "I", "update": "U", "delete": "D"}.get(kind)    # <-- 'I' / 'U' / 'D' from kind
    return {
        "op": op,
        "lsn": lsn,
        "before": json.dumps(before) if before is not None else None,                          # <-- JSON string or None
        "after": json.dumps(after) if after is not None else None,                           # <-- JSON string or None
        "_ingested_at": datetime.now(),
    }


# GAP 3 — advance the slot AFTER the write, up to the last LSN we durably stored.
#   Only reached once write_bronze() has succeeded. Which function moves a logical
#   slot's bookmark forward to a given LSN?
def advance_slot(conn, upto_lsn: str) -> None:
    conn.execute("SELECT pg_replication_slot_advance(%s, %s)", (SLOT, upto_lsn))   # <-- fill the function name
# ════════════════════════════════════════════════════════════════════════════


def poll_once(conn) -> int:
    rows = read_changes(conn)                    # peek (GAP 1)
    if not rows:
        return 0
    # group this batch's records by table -> {table: [record, ...]}
    by_table: dict[str, list] = {}
    for lsn, data in rows:
        parsed = parse_change(data)
        if parsed is None:
            continue                             # skip BEGIN/COMMIT
        table, kind, before, after = parsed
        by_table.setdefault(table, []).append(to_record(kind, before, after, lsn))   # GAP 2

    # Advance to the LAST lsn in the batch — a COMMIT boundary. Logical decoding delivers
    # whole transactions and only confirms at commit; advancing to a data row's lsn
    # (mid-transaction) makes Postgres re-emit that entire transaction forever.
    last_lsn = rows[-1][0]
    total = 0
    for table, records in by_table.items():      # 1) DATA FIRST (each table -> its folder)
        out = write_bronze(records, table)
        total += len(records)
        print(f"  +{len(records):>4} {table:12s} -> {table}/{out.name}")
    advance_slot(conn, last_lsn)                 # 2) BOOKMARK SECOND (GAP 3)
    return total


def main() -> None:
    once = len(sys.argv) > 1 and sys.argv[1] == "once"   # one-shot: poll once and exit
    print(f"CDC consumer on slot '{SLOT}'"
          + (" — single poll" if once else f" — polling every {POLL_SECONDS}s. Ctrl-C to stop."))
    with psycopg.connect(DSN, autocommit=True) as conn:
        while True:
            n = poll_once(conn)
            if n == 0:
                print("  (idle)")
            if once:
                break
            time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
