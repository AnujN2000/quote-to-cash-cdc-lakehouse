# Databricks notebook source
# Silver SCD2 on Databricks (Delta) — the cloud port of src/silver_scd2.py.
# SAME logic: full-rebuild versioned dimension from the bronze log (idempotent, lsn-ordered).
# Bindings changed: spark provided; reads workspace.bronze.customers (Delta); writes
# workspace.silver.customers_scd2 (Delta); INSERT OVERWRITE for the full rebuild.
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
TARGET = f"{CATALOG}.silver.customers_scd2"

KEY = "customer_id"
TRACKED = ["name", "email", "country"]
ROW_SCHEMA = "customer_id string, name string, email string, country string, created_at string, updated_at string"


def build_versions():
    events = spark.table(f"{CATALOG}.bronze.customers")        # <-- bronze DELTA table
    parsed = (events
        .select("op", "lsn", F.from_json(F.coalesce("after", "before"), ROW_SCHEMA).alias("r"))
        .select("op", "lsn", "r.*"))
    typed = parsed.select(
        "op", "lsn",
        F.col("customer_id").cast("bigint").alias("customer_id"),
        "name", "email", "country",
        F.col("created_at").cast("timestamp").alias("created_at"),   # entity birth — floors v1
        F.col("updated_at").cast("timestamp").alias("valid_from"),
    )
    typed = typed.withColumn(
        "lsn_ord",
        F.conv(F.split("lsn", "/")[0], 16, 10).cast("long") * F.lit(4294967296)
        + F.conv(F.split("lsn", "/")[1], 16, 10).cast("long"),
    )
    typed = typed.withColumn("is_deleted", F.col("op") == "D")

    w = Window.partitionBy(KEY).orderBy("lsn_ord")
    sig = F.struct(*TRACKED, "is_deleted")

    # collapse consecutive-identical states (materialize the window result, THEN filter)
    prev_sig = F.lag(sig).over(w)
    changed = F.isnull(prev_sig) | ~prev_sig.eqNullSafe(sig)
    versions = (typed.withColumn("changed", changed)
                     .filter(F.col("changed"))
                     .drop("changed"))

    # FLOOR the FIRST version per key to the entity's birth (created_at), not first-capture
    # time. Otherwise the whole pre-capture past is orphaned — facts older than our first CDC
    # sighting match no version. Later versions keep valid_from = updated_at (real change time).
    # Safe w.r.t. valid_to: version n's valid_to = version n+1's valid_from, so overriding the
    # FIRST version's own valid_from feeds nobody else's valid_to.
    versions = versions.withColumn("vnum", F.row_number().over(w))
    versions = versions.withColumn(
        "valid_from",
        F.when(F.col("vnum") == 1, F.col("created_at")).otherwise(F.col("valid_from")),
    )

    # close each version; flag the live one (compute valid_to BEFORE dropping tombstones)
    versions = versions.withColumn("valid_to", F.lead("valid_from").over(w))
    versions = versions.withColumn("is_current", F.isnull("valid_to") & ~F.col("is_deleted"))

    return (versions.filter(~F.col("is_deleted"))
                    .select(KEY, *TRACKED, "valid_from", "valid_to", "is_current"))


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TARGET} (
        customer_id bigint, name string, email string, country string,
        valid_from timestamp, valid_to timestamp, is_current boolean
    )
""")

build_versions().createOrReplaceTempView("versions")
spark.sql(f"INSERT OVERWRITE {TARGET} SELECT * FROM versions")

n = spark.table(TARGET).count()
cur = spark.table(TARGET).filter("is_current").count()
multi = spark.sql(f"""
    SELECT customer_id, count(*) v FROM {TARGET} GROUP BY customer_id HAVING count(*) > 1
""").count()
dbutils.notebook.exit(f"rows={n} current={cur} customers_with_history={multi}")
