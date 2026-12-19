"""Silver — the bookings LEDGER. A different silver shape from the SCD1 MERGE tables.

booking_events is an APPEND-ONLY signed ledger (BOOK/DEBOOK/REBOOK). Its "current state" is
NOT the newest row per key (like SCD1) — it is the SUM of the signed amounts per item. So this
silver:
  1. demo.silver.booking_events — the cleaned, typed, DEDUPED event log (idempotency: bronze is
     at-least-once, so dedup by event_id; events are immutable so any copy is fine).
  2. demo.silver.item_bookings  — the rollup: net committed value per item = SUM(booking_amount),
     + n_events / n_amendments (the amendment history, countable).
Then it reconciles the DUAL TRUTH: operational (order_items, immutable original) vs financial
(ledger net). Unamended items match; amended ones differ by exactly their amendment.

Run: docker exec spark-iceberg spark-submit /home/iceberg/src/bookings_ledger.py
"""
from pyspark.sql import SparkSession, functions as F

CDC_BRONZE = "/home/iceberg/data/cdc_bronze/booking_events"
ROW_SCHEMA = ("event_id string, item_id string, order_id string, customer_id string, "
              "product_id string, event_type string, reason_code string, qty string, "
              "unit_price string, booking_amount string, reverses_event_id string, "
              "currency string, effective_date string, posted_at string")


def main():
    spark = SparkSession.builder.appName("bookings-ledger").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.silver")

    events = spark.read.parquet(CDC_BRONZE)             # all events: 'r' baseline + 'I' from ticks
    parsed = (events
        .select(F.from_json(F.coalesce("after", "before"), ROW_SCHEMA).alias("r"))
        .select("r.*"))
    typed = parsed.select(
        F.col("event_id").cast("bigint").alias("event_id"),
        F.col("item_id").cast("bigint").alias("item_id"),
        F.col("order_id").cast("bigint").alias("order_id"),
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.col("product_id").cast("bigint").alias("product_id"),
        "event_type", "reason_code",
        F.col("qty").cast("int").alias("qty"),
        F.col("unit_price").cast("decimal(10,2)").alias("unit_price"),
        F.col("booking_amount").cast("decimal(12,2)").alias("booking_amount"),   # money, exact
        F.col("reverses_event_id").cast("bigint").alias("reverses_event_id"),
        "currency",
        F.col("effective_date").cast("date").alias("effective_date"),
        F.col("posted_at").cast("timestamp").alias("posted_at"),
    )
    # idempotency: bronze is at-least-once; events are immutable → one row per event_id.
    deduped = typed.dropDuplicates(["event_id"])
    deduped.writeTo("demo.silver.booking_events").using("iceberg").createOrReplace()

    # rollup: net committed value per item (the signed SUM — the whole point of a ledger).
    item_net = (deduped.groupBy("item_id", "order_id", "customer_id", "product_id")
        .agg(F.sum("booking_amount").alias("net_booked"),
             F.count("*").alias("n_events"),
             F.sum(F.when(F.col("reason_code") != "INITIAL", 1).otherwise(0)).alias("n_amendments")))
    item_net.writeTo("demo.silver.item_bookings").using("iceberg").createOrReplace()

    # ── DUAL-TRUTH reconciliation: operational (order_items) vs financial (ledger net) ──
    oi = spark.table("demo.silver.order_items").select(
        "item_id", (F.col("qty") * F.col("unit_price")).cast("decimal(12,2)").alias("operational_value"))
    recon = item_net.join(oi, "item_id", "full")
    summary = recon.agg(
        F.count("*").alias("items"),
        F.sum(F.when(F.col("operational_value") == F.col("net_booked"), 1).otherwise(0)).alias("match"),
        F.sum(F.when(F.col("operational_value") != F.col("net_booked"), 1).otherwise(0)).alias("differ"),
        F.sum("operational_value").alias("total_operational"),
        F.sum("net_booked").alias("total_financial"),
    ).collect()[0]

    print(f"=== silver.booking_events (deduped log): {spark.table('demo.silver.booking_events').count():,} events ===")
    print(f"=== silver.item_bookings (net per item): {item_net.count():,} items ===")
    print("=== DUAL-TRUTH reconciliation (operational order_items vs financial ledger) ===")
    print(f"  items={summary['items']:,}  match={summary['match']:,}  differ(amended)={summary['differ']:,}")
    print(f"  total_operational={summary['total_operational']}  total_financial={summary['total_financial']}")
    print(f"  net_amendment_effect={summary['total_financial'] - summary['total_operational']}")
    print("=== sample amended items (ledger != operational) ===")
    recon.filter("operational_value <> net_booked").select(
        "item_id", "operational_value", "net_booked", "n_amendments").show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
