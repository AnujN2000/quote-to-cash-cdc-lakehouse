# Databricks notebook source
# Build workspace.bronze.products from the uploaded Volume parquet (CTAS equivalent in PySpark,
# so it runs on serverless JOBS compute rather than the SQL warehouse).
CATALOG = "workspace"
df = spark.read.parquet(f"/Volumes/{CATALOG}/bronze/cdc_raw/products")
df.write.mode("overwrite").saveAsTable(f"{CATALOG}.bronze.products")

from pyspark.sql import functions as F
counts = (spark.table(f"{CATALOG}.bronze.products")
          .groupBy("op").count().orderBy("op")
          .collect())
dbutils.notebook.exit(" | ".join(f"{r['op']}={r['count']}" for r in counts))
