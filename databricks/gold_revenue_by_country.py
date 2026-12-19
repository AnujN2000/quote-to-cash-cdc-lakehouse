# Databricks notebook source
# Gold — the point-in-time, SCD2-aware fact→dimension join + a business mart.
#
# THE hard problem this layer earns its name on: an order placed in May must be attributed
# to the customer's country AS IT WAS in May (the version valid at order_ts), NOT today's
# country. That is what SCD2 was built for; without this join, SCD2 is academic.
#
# Two pieces:
#   1. gold.fct_orders_enriched — each order joined to the customer VERSION valid at order_ts,
#      with an UNKNOWN-MEMBER fallback so orders with a dimension gap are NOT dropped (revenue
#      must reconcile; the gap must stay visible + backfillable).
#   2. gold.revenue_by_country  — revenue grouped by country-at-order-time (the mart).
CATALOG = "workspace"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")

# ── 1. Point-in-time join with unknown-member fallback ──────────────────────────
# LEFT JOIN keeps every order; the point-in-time predicate picks the version whose validity
# window contains order_ts. coalesce(...) routes a no-match order to the sentinel 'UNKNOWN'
# member instead of NULL — so it still counts, and is countable.
spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.fct_orders_enriched AS
SELECT
    o.order_id,
    o.customer_id,
    o.order_ts,
    o.amount,
    o.status,
    coalesce(c.customer_id, -1)        AS dim_customer_id,
    coalesce(c.country, 'UNKNOWN')     AS country_at_order,
    (c.customer_id IS NULL)            AS is_dim_gap          -- the measurable late-arriving flag
FROM {CATALOG}.silver.orders o
LEFT JOIN {CATALOG}.silver.customers_scd2 c
    ON o.customer_id = c.customer_id
   AND o.order_ts >= c.valid_from
   AND (o.order_ts < c.valid_to OR c.valid_to IS NULL)
""")

# ── 2. The business mart: revenue by country-AT-ORDER-TIME ──────────────────────
# amount has ~2% NULLs (dirty source); SUM ignores NULL, but count them so the mart is honest.
spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.revenue_by_country AS
SELECT
    country_at_order,
    count(*)                               AS orders,
    sum(amount)                            AS revenue,
    count(*) - count(amount)               AS null_amount_orders,
    sum(CASE WHEN is_dim_gap THEN 1 ELSE 0 END) AS dim_gap_orders
FROM {CATALOG}.gold.fct_orders_enriched
GROUP BY country_at_order
ORDER BY revenue DESC
""")

fct = spark.table(f"{CATALOG}.gold.fct_orders_enriched")
total = fct.count()
gaps = fct.filter("is_dim_gap").count()
dbutils.notebook.exit(f"fct_rows={total} dim_gaps={gaps} ({round(100*gaps/total,1)}%)")
