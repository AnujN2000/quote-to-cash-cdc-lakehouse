# Databricks notebook source
# Lakeflow Declarative Pipeline (DLT) — managed SCD2 on customers via APPLY CHANGES.
#
# THE COMPARISON: this is the managed equivalent of the hand-rolled databricks/silver_scd2.py.
# Everything that file does with window functions (dedup, order-by-lsn, open/close versions,
# collapse no-op changes) is replaced by the FOUR declarations in apply_changes() below.
#
# Writes workspace.silver.customers_scd2_managed so we can diff it against the hand-rolled
# workspace.silver.customers_scd2.
import dlt
from pyspark.sql import functions as F

CATALOG = "workspace"
ROW_SCHEMA = "customer_id string, name string, email string, country string, created_at string, updated_at string"


# A streaming view over the bronze change log, parsed + typed into the shape APPLY CHANGES
# consumes: one row per change event, carrying the key, the tracked attrs, the op, and the
# sequencing column. We compute lsn_ord (hi/lo hex -> comparable int) — the SAME ordering axis
# as the hand-rolled version — to SEQUENCE BY.
@dlt.view
def customers_changes():
    events = spark.readStream.table(f"{CATALOG}.bronze.customers")
    parsed = (events
        .select("op", "lsn", F.from_json(F.coalesce("after", "before"), ROW_SCHEMA).alias("r"))
        .select("op", "lsn", "r.*"))
    return parsed.select(
        F.col("customer_id").cast("bigint").alias("customer_id"),
        "name", "email", "country",
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        "op",
        (F.conv(F.split("lsn", "/")[0], 16, 10).cast("long") * F.lit(4294967296)
         + F.conv(F.split("lsn", "/")[1], 16, 10).cast("long")).alias("lsn_ord"),
    )


dlt.create_streaming_table(f"{CATALOG}.silver.customers_scd2_managed")

# The managed SCD2 — the whole of silver_scd2.py's window logic, as four declarations:
dlt.apply_changes(
    target=f"{CATALOG}.silver.customers_scd2_managed",
    source="customers_changes",
    keys=["customer_id"],                 # the natural key (our KEY)
    sequence_by=F.col("lsn_ord"),         # order by commit position (our lsn ordering)
    apply_as_deletes=F.expr("op = 'D'"),  # a 'D' closes the version (our tombstone handling)
    except_column_list=["op", "lsn_ord"], # control columns, not stored
    stored_as_scd_type=2,                 # <-- open/close versions, __START_AT / __END_AT
    track_history_column_list=["name", "email", "country"],  # TRACKED attrs (collapse no-op changes)
)
