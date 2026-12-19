# Databricks notebook source
# Silver SCD1 on Databricks (Delta) — the cloud port of src/silver_merge.py.
# SAME spec-driven logic (newest-per-key by lsn -> MERGE INTO). Only the bindings changed:
#   - `spark` is provided by Databricks (no SparkSession.builder)
#   - reads the BRONZE DELTA TABLES (workspace.bronze.*), not local parquet
#   - writes Delta tables in workspace.silver (Delta is the Databricks default)
#   - 3-level names: workspace.<schema>.<table>
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"

# ── The per-table CONTRACTS — identical to local (the only table-shaped input). ──
SPECS = {
    "orders": {
        "pk": "order_id",
        "columns": [
            ("order_id", "bigint"), ("customer_id", "bigint"), ("order_ts", "timestamp"),
            ("amount", "decimal(10,2)"), ("status", "string"), ("updated_at", "timestamp"),
        ],
    },
    "customers": {
        "pk": "customer_id",
        "columns": [
            ("customer_id", "bigint"), ("name", "string"), ("email", "string"),
            ("country", "string"), ("created_at", "timestamp"), ("updated_at", "timestamp"),
        ],
    },
    "order_items": {
        "pk": "item_id",
        "columns": [
            ("item_id", "bigint"), ("order_id", "bigint"), ("product", "string"),
            ("qty", "int"), ("unit_price", "decimal(10,2)"),
        ],
    },
}


def row_schema(cols):
    return ", ".join(f"{name} string" for name, _ in cols)


def create_ddl(table, cols):
    coldefs = ",\n            ".join(f"{name} {typ}" for name, typ in cols)
    return f"CREATE TABLE IF NOT EXISTS {CATALOG}.silver.{table} (\n            {coldefs}\n        )"


def merge_sql(table, pk, cols):
    names = [n for n, _ in cols]
    non_pk = [n for n in names if n != pk]
    set_clause = ", ".join(f"t.{c} = s.{c}" for c in non_pk)
    insert_cols = ", ".join(names)
    insert_vals = ", ".join(f"s.{c}" for c in names)
    return f"""
        MERGE INTO {CATALOG}.silver.{table} t USING changes s ON t.{pk} = s.{pk}
        WHEN MATCHED AND s.op = 'D'      THEN DELETE
        WHEN MATCHED AND s.op <> 'D'     THEN UPDATE SET {set_clause}
        WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """


def build_changes(table, spec):
    pk, cols = spec["pk"], spec["columns"]
    events = spark.table(f"{CATALOG}.bronze.{table}")          # <-- read the BRONZE DELTA TABLE
    parsed = (events
        .select("op", "lsn", F.from_json(F.coalesce("after", "before"), row_schema(cols)).alias("r"))
        .select("op", "lsn", "r.*"))
    typed = parsed.select("op", "lsn", *[F.col(n).cast(t).alias(n) for n, t in cols])
    typed = typed.withColumn(
        "lsn_ord",
        F.conv(F.split("lsn", "/")[0], 16, 10).cast("long") * F.lit(4294967296)
        + F.conv(F.split("lsn", "/")[1], 16, 10).cast("long"),
    )
    w = Window.partitionBy(pk).orderBy(F.col("lsn_ord").desc())
    return (typed.withColumn("rn", F.row_number().over(w))
                 .filter(F.col("rn") == 1)
                 .drop("rn", "lsn_ord"))


def process_table(table, spec):
    spark.sql(create_ddl(table, spec["columns"]))
    build_changes(table, spec).createOrReplaceTempView("changes")
    spark.sql(merge_sql(table, spec["pk"], spec["columns"]))
    return spark.table(f"{CATALOG}.silver.{table}").count()


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
results = []
for table, spec in SPECS.items():
    if spark.catalog.tableExists(f"{CATALOG}.bronze.{table}"):   # discover: spec + bronze exists
        n = process_table(table, spec)
        results.append(f"{table}={n}")

dbutils.notebook.exit(" | ".join(results))                      # return a summary to the runner
