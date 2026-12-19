"""Gold — the enriched fact + marts on the coherent lifecycle data.

TWO point-in-time SCD2 joins now:
  - customer country/segment AS AT order time (customers_scd2)
  - product list price AS AT order time (products_scd2)
Revenue comes from the FINANCIAL truth (item_bookings net), not a static order amount — so
rebook/debook amendments flow through to the marts. Unknown-member handling keeps the
deliberate late-arrivers countable, and gold reconciles to the ledger.

Run: docker exec spark-iceberg spark-submit /home/iceberg/src/gold_lifecycle.py
"""
from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("gold-lifecycle").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.gold")

    spark.sql("""
        CREATE OR REPLACE TABLE demo.gold.fct_order_items AS
        SELECT
            oi.item_id, oi.order_id, o.customer_id, o.order_ts,
            oi.product_id, oi.qty, oi.unit_price,
            COALESCE(c.country, 'UNKNOWN')  AS country_at_order,   -- point-in-time customer
            COALESCE(c.segment, 'UNKNOWN')  AS segment_at_order,
            (c.customer_id IS NULL)         AS is_cust_gap,        -- the measurable late-arriving flag
            p.list_price                    AS product_price_at_order,  -- point-in-time product price
            b.net_booked                    AS financial_net       -- the ledger truth (post-amendment)
        FROM demo.silver.order_items oi
        JOIN demo.silver.orders o ON oi.order_id = o.order_id
        LEFT JOIN demo.silver.customers_scd2 c
            ON o.customer_id = c.customer_id
           AND o.order_ts >= c.valid_from AND (o.order_ts < c.valid_to OR c.valid_to IS NULL)
        LEFT JOIN demo.silver.products_scd2 p
            ON oi.product_id = p.product_id
           AND o.order_ts >= p.valid_from AND (o.order_ts < p.valid_to OR p.valid_to IS NULL)
        LEFT JOIN demo.silver.item_bookings b ON oi.item_id = b.item_id
    """)

    spark.sql("""
        CREATE OR REPLACE TABLE demo.gold.revenue_by_country AS
        SELECT country_at_order,
               count(*)                                 AS items,
               round(sum(financial_net), 2)             AS revenue,
               sum(CASE WHEN is_cust_gap THEN 1 ELSE 0 END) AS cust_gap_items
        FROM demo.gold.fct_order_items
        GROUP BY country_at_order ORDER BY revenue DESC
    """)

    print("=== gold.revenue_by_country (revenue = financial ledger net, by country AT order time) ===")
    spark.table("demo.gold.revenue_by_country").show(truncate=False)
    # reconcile gold back to the ledger: gold revenue must equal silver item_bookings net total
    g = spark.sql("SELECT round(sum(financial_net),2) r FROM demo.gold.fct_order_items").collect()[0]["r"]
    s = spark.sql("SELECT round(sum(net_booked),2) r FROM demo.silver.item_bookings").collect()[0]["r"]
    print(f"=== reconciliation: gold revenue {g} == ledger net {s}  -> {'OK' if g == s else 'MISMATCH'} ===")
    spark.stop()


if __name__ == "__main__":
    main()
