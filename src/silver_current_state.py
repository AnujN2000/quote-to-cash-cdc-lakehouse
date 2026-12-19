"""Silver — collapse the CDC change log into current state.

cdc_bronze is a LOG: many events per order, at-least-once duplicates, deletes. Silver
answers the question the log makes hard: "what is each order's state right now?"

Rule: per order_id, the NEWEST change wins (highest lsn). If that newest change is a
DELETE, the order no longer exists. Otherwise its current row is the event's `after`
image. Dedup-by-lsn falls out for free. This is exactly a lakehouse MERGE/upsert, by hand.

NOTE: this reflects only orders that CHANGED since CDC began — not all 50k. Full current
state = the initial snapshot MERGE-d with this CDC stream (a later step).

Run: .venv/bin/python src/silver_current_state.py
"""
import glob
import json
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
CDC_BRONZE = ROOT / "data" / "cdc_bronze"


def load_events() -> list[dict]:
    rows = []
    for f in sorted(glob.glob(str(CDC_BRONZE / "*.parquet"))):
        rows += pq.read_table(f).to_pylist()
    return rows


# ── GIVEN: the order_id lives inside the JSON (after for I/U, before for D). ──
def order_id_of(event: dict) -> str:
    row = json.loads(event["after"] or event["before"])
    return row["order_id"]


# GAP 1 — turn an lsn string "hi/lo" (two BASE-16 numbers) into one comparable integer,
#   so "newest" means the truly-largest commit position. Hint: shift hi up by 32 bits,
#   OR in the low part. int(x, 16) parses hex.

# "newest event for order X" = "event with the largest LSN for order X."
def lsn_key(lsn: str) -> int:
    hi, lo = lsn.split("/")
    return (int(hi,16) << 32) | int(lo,16)      # <-- combine hi and lo into one int

def current_state(events: list[dict]) -> list[dict]:
    latest: dict[str, dict] = {}         # order_id -> newest event seen so far
    for e in events:
        oid = order_id_of(e)
        if oid not in latest or lsn_key(e["lsn"]) > lsn_key(latest[oid]["lsn"]):
            latest[oid] = e

    # GAP 2 — build the final rows from `latest`:
    #   - if the newest event's op is 'D', SKIP it (deleted -> not in current state)
    #   - otherwise the current row is json.loads(e["after"])
    result = []
    for oid, e in latest.items():
        if e["op"] == "D":
            continue
        result.append(json.loads(e["after"]))
    return result


def main() -> None:
    events = load_events()
    rows = current_state(events)
    print(f"{len(events)} change events -> {len(rows)} current orders")
    for r in sorted(rows, key=lambda r: int(r["order_id"])):
        print(f"  order {r['order_id']}: status={r['status']} amount={r['amount']}")


if __name__ == "__main__":
    main()
