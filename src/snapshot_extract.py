"""Step 2 — the naive full-snapshot extract, and a proof of why Parquet.

This does two things:
  1. Extracts the ENTIRE orders table from Postgres and writes it two ways: CSV and
     Parquet. This is the naive extract — no watermark, no state, reads everything
     every time. In later steps we will run headlong into why "everything every time"
     does not scale, and fix it.
  2. Proves, with numbers from your own data rather than assertion, the three reasons
     Parquet beats CSV: size (compression), column projection (columnar reads),
     and types (self-describing, incl. money and NULLs).

Run it:
    .venv/bin/python src/snapshot_extract.py
"""
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import create_engine

# postgresql+psycopg  => SQLAlchemy, using the modern psycopg (v3) driver.
# Host is localhost:5432 because we mapped that port out of the container in compose.
DB_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/shop"

OUT = Path(__file__).resolve().parent.parent / "data"
CSV_PATH = OUT / "orders.csv"
PARQUET_PATH = OUT / "orders.parquet"


def extract_full_snapshot() -> pd.DataFrame:
    """Read the whole table. Note what is NOT here: no WHERE clause, no 'since last run'.
    That absence is the definition of a full snapshot — and the thing Step 3 attacks."""
    engine = create_engine(DB_URL)
    # SELECT * with no filter: pull all 50k rows across the wire, every single run.
    df = pd.read_sql("SELECT * FROM orders ORDER BY order_id", engine)
    engine.dispose()
    return df


def human(n_bytes: int) -> str:
    for unit in ("B", "KB", "MB"):
        if n_bytes < 1024:
            return f"{n_bytes:,.1f} {unit}"
        n_bytes /= 1024
    return f"{n_bytes:,.1f} GB"


def prove_size(df: pd.DataFrame) -> None:
    """Reason 1: compression. Write both formats, compare bytes on disk."""
    df.to_csv(CSV_PATH, index=False)
    # snappy is the lakehouse-default codec: fast, splittable, good-enough ratio.
    df.to_parquet(PARQUET_PATH, engine="pyarrow", compression="snappy", index=False)

    csv_sz = CSV_PATH.stat().st_size
    pq_sz = PARQUET_PATH.stat().st_size
    print("\n=== Reason 1: size on disk (compression) ===")
    print(f"  CSV      {human(csv_sz)}")
    print(f"  Parquet  {human(pq_sz)}   ({csv_sz / pq_sz:.1f}x smaller)")


def prove_column_projection() -> None:
    """Reason 2: columnar layout lets a reader touch only the columns it needs.

    We do NOT have to guess at this — Parquet records the compressed size of every
    column in its footer. Reading `status` alone means reading only status's bytes.
    In a row format (CSV) there is no such thing: to get one column you read them all.
    """
    pf = pq.ParquetFile(PARQUET_PATH)
    meta = pf.metadata
    # Sum each column's compressed bytes across all row groups.
    col_bytes: dict[str, int] = {}
    for rg in range(meta.num_row_groups):
        for c in range(meta.num_columns):
            col = meta.row_group(rg).column(c)
            name = col.path_in_schema
            col_bytes[name] = col_bytes.get(name, 0) + col.total_compressed_size

    total = sum(col_bytes.values())
    print("\n=== Reason 2: column projection (per-column bytes in Parquet) ===")
    for name, b in col_bytes.items():
        print(f"  {name:12s} {human(b):>10}   {b / total:5.1%} of file")
    analytical = col_bytes["status"] + col_bytes["amount"]
    print(f"  -> a query needing only status+amount reads {analytical / total:.0%} of the file.")
    print("     CSV has no way to do this: every query reads 100% of every row.")


def prove_types() -> None:
    """Reason 3: types. Read each format back and inspect what the values BECAME.

    The CSV round-trip is where correctness quietly dies: money turns into float,
    timestamps into strings, and NULL becomes indistinguishable from empty.
    """
    print("\n=== Reason 3: types survive the round-trip? ===")

    from_pq = pd.read_parquet(PARQUET_PATH, columns=["amount", "updated_at"])
    from_csv = pd.read_csv(CSV_PATH, usecols=["amount", "updated_at"])

    print(f"  amount     Parquet dtype: {str(from_pq['amount'].dtype):18} "
          f"CSV dtype: {from_csv['amount'].dtype}")
    print(f"  updated_at Parquet dtype: {str(from_pq['updated_at'].dtype):18} "
          f"CSV dtype: {from_csv['updated_at'].dtype}")
    print("  (Parquet gives back real decimal/timestamp; CSV gives float64 + object-string,")
    print("   i.e. you must re-parse the timestamp and you have put MONEY into a float.)")


def main() -> None:
    OUT.mkdir(exist_ok=True)
    df = extract_full_snapshot()
    print(f"extracted {len(df):,} rows, {len(df.columns)} columns from postgres.orders")
    prove_size(df)
    prove_column_projection()
    prove_types()
    print(f"\nfiles written under {OUT}/\n")


if __name__ == "__main__":
    main()
