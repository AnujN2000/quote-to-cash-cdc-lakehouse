"""Silver on Iceberg — the hand-written reduce, now a Spark MERGE INTO a real Iceberg table.

GENERALIZED (Step 5): one engine, driven by a per-table SPEC. For each table it reads the
unified bronze change-log (snapshot 'r' events + streaming c/u/d), dedups to newest-per-key
by lsn, and MERGEs into demo.silver.<table> (delete removes; else upsert). Same logic as the
orders-only version — only the table-shaped parts (schema, types, pk) now come from SPECS.

Run inside the Spark container:
    docker exec spark-iceberg spark-submit /home/iceberg/src/silver_merge.py
"""
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

CDC_BRONZE = "/home/iceberg/data/cdc_bronze"


# ════════════════════════════════════════════════════════════════════════════
# GAP — the per-table CONTRACTS. This hand-declared spec is the ONLY thing that
# differs between tables; the engine below is fully generic and reads it.
#
# For EACH table fill:
#     "pk":      the primary-key column name (drives BOTH the dedup window and the MERGE ON)
#     "columns": [(name, spark_type), ...]  — the typed column list you GUARANTEE in silver.
#                Types are YOUR decisions, not the source's: money -> decimal(10,2) NEVER
#                float (Step 2 lesson); ids -> bigint; timestamps -> timestamp; text -> string.
#                Order doesn't affect correctness, but list them in table order for sanity.
#
# Where to find each table's columns: postgres/init/01_orders.sql and
# postgres/init/02_customers_order_items.sql (the source DDL).
#
# NOTE: hand-declaring is fine at 3 tables (you SEE the contract). It does NOT scale to
# hundreds — that's what a Schema Registry (Phase 5) replaces this with, carrying schemas
# with the data instead of typing them here.
SPECS: dict[str, dict] = {
    "orders": { "pk": "order_id", "columns": [
        ("order_id", "bigint"), ("contract_id", "bigint"), ("customer_id", "bigint"),
        ("order_ts", "timestamp"), ("status", "string"),
        ("created_at", "timestamp"), ("updated_at", "timestamp") ] },
    "customers": { "pk": "customer_id", "columns": [
        ("customer_id", "bigint"), ("name", "string"), ("email", "string"), ("country", "string"),
        ("segment", "string"), ("created_at", "timestamp"), ("updated_at", "timestamp") ] },
    "order_items": { "pk": "item_id", "columns": [
        ("item_id", "bigint"), ("order_id", "bigint"), ("product_id", "bigint"),
        ("qty", "int"), ("unit_price", "decimal(10,2)"), ("created_at", "timestamp") ] },
    "products": { "pk": "product_id", "columns": [
        ("product_id", "bigint"), ("product_name", "string"), ("category", "string"),
        ("list_price", "decimal(10,2)"), ("created_at", "timestamp"), ("updated_at", "timestamp") ] },
    "quotes": { "pk": "quote_id", "columns": [
        ("quote_id", "bigint"), ("customer_id", "bigint"), ("quote_date", "date"),
        ("valid_until", "date"), ("status", "string"), ("amount", "decimal(12,2)"),
        ("created_at", "timestamp"), ("updated_at", "timestamp") ] },
    "contracts": { "pk": "contract_id", "columns": [
        ("contract_id", "bigint"), ("quote_id", "bigint"), ("customer_id", "bigint"),
        ("start_date", "date"), ("end_date", "date"), ("term_months", "int"),
        ("billing_freq", "string"), ("status", "string"),
        ("created_at", "timestamp"), ("updated_at", "timestamp") ] },
}


# ── GENERIC helpers: turn a spec into the four table-shaped SQL/DataFrame pieces. ──

def row_schema(cols: list[tuple]) -> str:
    """from_json schema: bronze JSON is untyped text, so parse EVERY column as string first,
    then cast below. -> 'order_id string, customer_id string, ...'."""
    return ", ".join(f"{name} string" for name, _ in cols)


def create_ddl(table: str, cols: list[tuple]) -> str:
    coldefs = ",\n            ".join(f"{name} {typ}" for name, typ in cols)
    return f"CREATE TABLE IF NOT EXISTS demo.silver.{table} (\n            {coldefs}\n        ) USING iceberg"


def merge_sql(table: str, pk: str, cols: list[tuple]) -> str:
    """The 3-clause reduce, in SQL, generated from the spec.
    UPDATE touches every non-pk column; INSERT lists every column. op is a control column
    (not stored), so it never appears in the column lists."""
    names = [n for n, _ in cols]
    non_pk = [n for n in names if n != pk]
    set_clause = ", ".join(f"t.{c} = s.{c}" for c in non_pk)
    insert_cols = ", ".join(names)
    insert_vals = ", ".join(f"s.{c}" for c in names)
    return f"""
        MERGE INTO demo.silver.{table} t USING changes s ON t.{pk} = s.{pk}
        WHEN MATCHED AND s.op = 'D'      THEN DELETE
        WHEN MATCHED AND s.op <> 'D'     THEN UPDATE SET {set_clause}
        WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """


def build_changes(spark, table: str, spec: dict):
    """Read this table's unified bronze log -> typed, deduped, newest-per-key change set."""
    pk, cols = spec["pk"], spec["columns"]

    events = spark.read.parquet(f"{CDC_BRONZE}/{table}")   # op, lsn, before, after, _ingested_at

    # Row image: `after` for insert/update/read, `before` for delete (so we keep the key).
    parsed = (events
        .select("op", "lsn", F.from_json(F.coalesce("after", "before"), row_schema(cols)).alias("r"))
        .select("op", "lsn", "r.*"))

    # Cast each string column to its CONTRACT type. text->decimal/timestamp is exact (never
    # goes through a float), because the bronze value is base-10 text.
    typed = parsed.select("op", "lsn", *[F.col(n).cast(t).alias(n) for n, t in cols])

    # lsn ordering key: "hi/lo" hex -> one comparable 64-bit number (hi = high 32 bits).
    typed = typed.withColumn(
        "lsn_ord",
        F.conv(F.split("lsn", "/")[0], 16, 10).cast("long") * F.lit(4294967296)
        + F.conv(F.split("lsn", "/")[1], 16, 10).cast("long"),
    )

    # Reduce to ONE row per key: newest by lsn (MERGE needs <=1 source row per key; also
    # kills at-least-once dups). The window partitions on the spec's pk.
    # Tie-breaker: snapshot 'r' can share an lsn with the next change; newest must be the
    # CHANGE, not the 'r' (op_rank r=0 < others=1), so order op_rank DESC alongside lsn_ord DESC.
    op_rank = F.when(F.col("op") == "r", 0).otherwise(1)
    w = Window.partitionBy(pk).orderBy(F.col("lsn_ord").desc(), op_rank.desc())
    latest = (typed.withColumn("rn", F.row_number().over(w))
                   .filter(F.col("rn") == 1)
                   .drop("rn", "lsn_ord"))
    return latest


def process_table(spark, table: str, spec: dict) -> None:
    spark.sql(create_ddl(table, spec["columns"]))
    changes = build_changes(spark, table, spec)
    changes.createOrReplaceTempView("changes")
    spark.sql(merge_sql(table, spec["pk"], spec["columns"]))

    n = spark.table(f"demo.silver.{table}").count()
    print(f"=== demo.silver.{table}: {n:,} rows after MERGE ===")


def main():
    spark = SparkSession.builder.appName("silver-merge").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.silver")

    # Discover which tables to process: a spec that also has a bronze folder on disk.
    bronze = Path(CDC_BRONZE)
    tables = [t for t in SPECS if (bronze / t).is_dir()]
    if not tables:
        raise SystemExit("no tables to process — is SPECS filled, and does bronze/<table> exist?")

    for table in tables:
        process_table(spark, table, SPECS[table])

    spark.stop()


if __name__ == "__main__":
    main()
