# SILVER — Nettoyage & Transformation

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="silver_customers")
def silver_customers():
    return (
        dp.read("bronze_customers")
        .dropDuplicates()
        .dropna(subset=["customer_id"])
        .withColumn("ingestion_date", F.current_date())
    )

@dp.table(name="silver_orders")
def silver_orders():
    return (
        dp.read("bronze_orders")
        .dropDuplicates()
        .dropna(subset=["order_id"])
        .withColumn("order_purchase_timestamp", F.to_timestamp(F.col("order_purchase_timestamp")))
        .withColumn("order_approved_at", F.to_timestamp(F.col("order_approved_at")))
        .withColumn("order_delivered_timestamp", F.to_timestamp(F.col("order_delivered_timestamp")))
        .withColumn("order_estimated_delivery_date", F.to_date(F.col("order_estimated_delivery_date")))
        .drop("order_estimated_delivery_date")
        .withColumn("ingestion_date", F.current_date())
    )

@dp.table(name="silver_order_items")
def silver_order_items():
    return (
        dp.read("bronze_order_items")
        .dropDuplicates()
        .dropna(subset=["order_id"])
        .filter(F.col("price") != 0)
        .withColumn("ingestion_date", F.current_date())
    )

@dp.table(name="silver_payments")
def silver_payments():
    return (
        dp.read("bronze_payments")
        .dropDuplicates()
        .dropna(subset=["order_id"])
        .withColumn("ingestion_date", F.current_date())
    )

@dp.table(name="silver_products")
def silver_products():
    return (
        dp.read("bronze_products")
        .dropDuplicates()
        .dropna(subset=["product_id"])
        .withColumn("ingestion_date", F.current_date())
    )