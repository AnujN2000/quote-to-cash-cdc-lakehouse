"""Silver SCD2 — the customer dimension as VERSIONED history, not current-state.

silver_merge.py collapses the change log to ONE current row per key (SCD Type 1 — history
is thrown away). This builds SCD Type 2: every tracked-attribute change CLOSES the old
version (stamps valid_to) and OPENS a new one (is_current=true, open valid_to). A fact from
July then joins to the version valid in July, not to whatever the value is today.

Design (the hand-built, transparent way — Databricks' APPLY CHANGES does this incrementally
for you later, and that's the contrast you'll draw on cloud):
  Rebuild the ENTIRE version table from the bronze log each run. Bronze IS the complete
  ordered change log, so the output is a deterministic function of it — idempotent, and
  out-of-order-safe because we order by lsn (never by wall-clock).

The four interviewer probes, and where each lives:
  1. Version boundary  -> valid_from = updated_at (business time). ORDER by lsn, not time.
  2. Out-of-order      -> ordering by lsn_ord (commit order) makes it a non-issue.
  3. Version only on REAL change -> collapse consecutive-identical tracked states (GAP 1).
  4. Deletes           -> a 'D' closes the current version, opens nothing (handled below).

Run inside the Spark container:
    docker exec spark-iceberg spark-submit /home/iceberg/src/silver_scd2.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

CDC_BRONZE = "/home/iceberg/data/cdc_bronze/customers"
TARGET = "demo.silver.customers_scd2"

# The natural key + the TRACKED descriptive attributes (name, email, country) + the boundary
# clock (updated_at). Parsed as strings first (bronze JSON is untyped), typed below.
KEY = "customer_id"
TRACKED = ["name", "email", "country", "segment"]   # a change in ANY of these cuts a new version
ROW_SCHEMA = "customer_id string, name string, email string, country string, segment string, created_at string, updated_at string"


def build_versions(spark):
    events = spark.read.parquet(CDC_BRONZE)   # op, lsn, before, after, _ingested_at

    # Row image: after for r/I/U; before for D (so a delete still carries the key + last state).
    parsed = (events
        .select("op", "lsn", F.from_json(F.coalesce("after", "before"), ROW_SCHEMA).alias("r"))
        .select("op", "lsn", "r.*"))

    typed = parsed.select(
        "op", "lsn",
        F.col("customer_id").cast("bigint").alias("customer_id"),
        "name", "email", "country", "segment",
        F.col("created_at").cast("timestamp").alias("created_at"),    # entity birth — floors v1
        F.col("updated_at").cast("timestamp").alias("valid_from"),   # boundary = business time
    )

    # lsn ordering key: "hi/lo" hex -> one comparable 64-bit number. THE ordering axis.
    typed = typed.withColumn(
        "lsn_ord",
        F.conv(F.split("lsn", "/")[0], 16, 10).cast("long") * F.lit(4294967296)
        + F.conv(F.split("lsn", "/")[1], 16, 10).cast("long"),
    )
    typed = typed.withColumn("is_deleted", F.col("op") == "D")

    # Tie-breaker: a snapshot 'r' (stamped with the boundary lsn) can collide with the next
    # change's lsn; at an equal lsn, 'r' reflects the pre-change state, so it sorts FIRST.
    op_rank = F.when(F.col("op") == "r", 0).otherwise(1)
    w = Window.partitionBy(KEY).orderBy("lsn_ord", op_rank)

    # A "state signature": the tracked attributes plus the deleted flag. Two consecutive events
    # with the SAME signature are NOT a real change (e.g. updated_at bumped but name/email/
    # country identical, or an at-least-once duplicate) and must NOT create a version.
    sig = F.struct(*TRACKED, "is_deleted")

    # ── GAP 1 — collapse consecutive-identical states (interviewer probe #3). ───────
    #   Keep an event ONLY when its signature DIFFERS from the previous event's (per key,
    #   in lsn order). The very first event per key is always kept.
    #   Hints:
    #     - previous signature: F.lag(sig).over(w)
    #     - first row: the lag is NULL -> keep it
    #     - null-safe compare: use  .eqNullSafe(...)  (plain != mis-handles null emails)
    #   Build a boolean column `changed`, then filter to it.
    #   Window functions can't live inside filter()/WHERE (WHERE runs before windowing), so
    #   materialize `changed` in a projection first, THEN filter on the materialized column.
    prev_sig = F.lag(sig).over(w)
    changed = F.isnull(prev_sig) | ~prev_sig.eqNullSafe(sig)   # true when state changed
    versions = (typed.withColumn("changed", changed)
                     .filter(F.col("changed"))
                     .drop("changed"))

    # ── GAP 2 — turn the retained events into valid_from / valid_to / is_current. ───
    #   valid_from is already set (updated_at). You need:
    #     - valid_to    = the NEXT version's valid_from, per key in lsn order (open/NULL for
    #                     the last). Which window function looks at the next row?  F.lead(...)
    #     - is_current  = this is the last version (valid_to IS NULL) AND it is not a delete.
    #   NOTE ordering: compute valid_to BEFORE dropping tombstones, so a trailing 'D' event
    #   supplies the valid_to that CLOSES the preceding real version.
    # FLOOR the first version per key to entity birth (created_at), not first-capture time —
    # else historical facts older than our first CDC sighting are orphaned.
    versions = versions.withColumn("vnum", F.row_number().over(w))
    versions = versions.withColumn(
        "valid_from",
        F.when(F.col("vnum") == 1, F.col("created_at")).otherwise(F.col("valid_from")),
    )

    versions = versions.withColumn("valid_to", F.lead("valid_from").over(w))
    versions = versions.withColumn("is_current", F.isnull("valid_to") & ~F.col("is_deleted"))

    # A delete is a version-CLOSER, not a version itself: it already handed its valid_from to
    # the prior version via lead() above, so drop the tombstone rows from the final table.
    final = (versions.filter(~F.col("is_deleted"))
                     .select(KEY, *TRACKED, "valid_from", "valid_to", "is_current"))
    return final


def main():
    spark = SparkSession.builder.appName("silver-scd2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.silver")
    spark.sql(f"DROP TABLE IF EXISTS {TARGET}")      # schema changed (+segment) → clean rebuild
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET} (
            customer_id bigint,
            name        string,
            email       string,
            country     string,
            segment     string,
            valid_from  timestamp,
            valid_to    timestamp,
            is_current  boolean
        ) USING iceberg
    """)

    # Full-rebuild: the version table is a pure function of the log, so replace it wholesale.
    build_versions(spark).createOrReplaceTempView("versions")
    spark.sql(f"INSERT OVERWRITE {TARGET} SELECT * FROM versions")

    n = spark.table(TARGET).count()
    cur = spark.table(TARGET).filter("is_current").count()
    print(f"=== {TARGET}: {n:,} version rows ({cur:,} current) ===")
    print("--- any customer with >1 version (real history) ---")
    spark.sql(f"""
        SELECT customer_id, country, valid_from, valid_to, is_current
        FROM {TARGET}
        WHERE customer_id IN (
            SELECT customer_id FROM {TARGET} GROUP BY customer_id HAVING count(*) > 1
        )
        ORDER BY customer_id, valid_from
    """).show(50, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
