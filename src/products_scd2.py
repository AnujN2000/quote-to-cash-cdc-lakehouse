"""Silver SCD2 for PRODUCTS — the catalog dimension as versioned price history.

This is the acceptable "clone" of silver_scd2.py (customers), with ONE meaningful difference:
the tracked attribute is MONEY (list_price, a decimal), not strings. The whole point is
catalog-price-over-time, so gold can answer "what did this product cost AT the time the order
line was booked" — a point-in-time join on price, mirroring the customer-country one.

Also includes the created_at FLOOR from the start (first version valid_from = product birth,
not first-capture time) — the fix we learned on customers so historical order lines aren't
orphaned.

Run: docker exec spark-iceberg spark-submit /home/iceberg/src/products_scd2.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

CDC_BRONZE = "/home/iceberg/data/cdc_bronze/products"
TARGET = "demo.silver.products_scd2"

KEY = "product_id"
# product_name is the NATURAL KEY (joins to order_items.product) — a key, not tracked.
# TRACKED = descriptive attributes whose change cuts a new version: category + list_price (money).
ROW_SCHEMA = "product_id string, product_name string, category string, list_price string, created_at string, updated_at string"


def build_versions(spark):
    events = spark.read.parquet(CDC_BRONZE)

    parsed = (events
        .select("op", "lsn", F.from_json(F.coalesce("after", "before"), ROW_SCHEMA).alias("r"))
        .select("op", "lsn", "r.*"))

    typed = parsed.select(
        "op", "lsn",
        F.col("product_id").cast("bigint").alias("product_id"),
        "product_name", "category",
        F.col("list_price").cast("decimal(10,2)").alias("list_price"),   # money, never float
        F.col("created_at").cast("timestamp").alias("created_at"),
        F.col("updated_at").cast("timestamp").alias("valid_from"),
    )

    typed = typed.withColumn(
        "lsn_ord",
        F.conv(F.split("lsn", "/")[0], 16, 10).cast("long") * F.lit(4294967296)
        + F.conv(F.split("lsn", "/")[1], 16, 10).cast("long"),
    )
    typed = typed.withColumn("is_deleted", F.col("op") == "D")

    # Tie-breaker: a snapshot 'r' is stamped with the boundary lsn = pg_current_wal_lsn(), which
    # can COLLIDE with the very next change's lsn. At an equal lsn, 'r' reflects the pre-change
    # boundary state, so it must sort BEFORE real changes (op_rank r=0 < others=1). Without this,
    # the tie breaks non-deterministically and the version chain scrambles.
    op_rank = F.when(F.col("op") == "r", 0).otherwise(1)
    w = Window.partitionBy(KEY).orderBy("lsn_ord", op_rank)
    sig = F.struct("category", "list_price", "is_deleted")   # tracked attrs + deleted flag

    # collapse consecutive-identical states (materialize, then filter — windows can't sit in WHERE)
    prev_sig = F.lag(sig).over(w)
    changed = F.isnull(prev_sig) | ~prev_sig.eqNullSafe(sig)
    versions = (typed.withColumn("changed", changed).filter(F.col("changed")).drop("changed"))

    # FLOOR the first version per key to product birth (created_at), not first-capture time.
    versions = versions.withColumn("vnum", F.row_number().over(w))
    versions = versions.withColumn(
        "valid_from",
        F.when(F.col("vnum") == 1, F.col("created_at")).otherwise(F.col("valid_from")),
    )

    versions = versions.withColumn("valid_to", F.lead("valid_from").over(w))
    versions = versions.withColumn("is_current", F.isnull("valid_to") & ~F.col("is_deleted"))

    return (versions.filter(~F.col("is_deleted"))
                    .select(KEY, "product_name", "category", "list_price",
                            "valid_from", "valid_to", "is_current"))


def main():
    spark = SparkSession.builder.appName("products-scd2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.silver")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET} (
            product_id   bigint,
            product_name string,
            category     string,
            list_price   decimal(10,2),
            valid_from   timestamp,
            valid_to     timestamp,
            is_current   boolean
        ) USING iceberg
    """)

    build_versions(spark).createOrReplaceTempView("versions")
    spark.sql(f"INSERT OVERWRITE {TARGET} SELECT * FROM versions")

    n = spark.table(TARGET).count()
    cur = spark.table(TARGET).filter("is_current").count()
    print(f"=== {TARGET}: {n:,} version rows ({cur:,} current) ===")
    spark.sql(f"""
        SELECT product_id, product_name, list_price, valid_from, valid_to, is_current
        FROM {TARGET} ORDER BY product_id, valid_from
    """).show(50, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
