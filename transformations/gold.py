# GOLD — Agrégations & KPIs

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="gold_sales_by_month")
def gold_sales_by_month():
    orders   = dp.read("silver_orders")
    payments = dp.read("silver_payments")
    return (
        orders.join(payments, "order_id", "left")
        .filter(F.col("order_status") == "delivered")
        .withColumn("year", F.year(F.col("order_purchase_timestamp")))
        .withColumn("month", F.to_date(F.date_trunc("month", F.col("order_purchase_timestamp"))))
        .groupBy("year", "month")
        .agg(
            F.round(F.sum("payment_value"), 2).alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders"),
            F.round(F.avg("payment_value"), 2).alias("avg_order_value")
        )
        .orderBy("year", "month")
    )

@dp.table(name="gold_top_products")
def gold_top_products():
    orders   = dp.read("silver_orders")
    items    = dp.read("silver_order_items")
    products = dp.read("silver_products")
    return (
        items.join(products, "product_id", "left")
        .join(orders, "order_id", "left")
        .withColumn("year", F.year(F.col("order_purchase_timestamp")))
        .groupBy("year", "product_id", "product_category_name")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.sum("price"), 2).alias("total_revenue"),
            F.round(F.avg("price"), 2).alias("avg_price")
        )
        .orderBy(F.desc("total_orders"))
    )

@dp.table(name="gold_customer_profile")
def gold_customer_profile():
    orders    = dp.read("silver_orders")
    payments  = dp.read("silver_payments")
    customers = dp.read("silver_customers")
    return (
        orders.join(payments, "order_id", "left")
        .join(customers, "customer_id", "left")
        .withColumn("year", F.year(F.col("order_purchase_timestamp")))
        .groupBy("year", "customer_id", "customer_city", "customer_state")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.sum("payment_value"), 2).alias("total_spent"),
            F.round(F.avg("payment_value"), 2).alias("avg_basket"),
            F.min("order_purchase_timestamp").alias("first_order"),
            F.max("order_purchase_timestamp").alias("last_order")
        )
        .orderBy(F.desc("total_spent"))
    )

@dp.table(name="gold_delivery_analysis")
def gold_delivery_analysis():
    return (
        dp.read("silver_orders")
        .filter(F.col("order_delivered_timestamp").isNotNull())
        .withColumn("year", F.year(F.col("order_purchase_timestamp")))
        .withColumn("delivery_days",
            F.datediff(
                F.col("order_delivered_timestamp"),
                F.col("order_purchase_timestamp")
            )
        )
        .groupBy("year", "order_status")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days"),
            F.min("delivery_days").alias("min_delivery_days"),
            F.max("delivery_days").alias("max_delivery_days")
        )
    )

@dp.table(name="gold_payment_analysis")
def gold_payment_analysis():
    orders   = dp.read("silver_orders")
    payments = dp.read("silver_payments")
    return (
        payments.join(orders, "order_id", "left")
        .withColumn("year", F.year(F.col("order_purchase_timestamp")))
        .groupBy("year", "payment_type")
        .agg(
            F.count("order_id").alias("total_transactions"),
            F.round(F.sum("payment_value"), 2).alias("total_revenue"),
            F.round(F.avg("payment_value"), 2).alias("avg_payment"),
            F.round(F.avg("payment_installments"), 1).alias("avg_installments")
        )
        .orderBy(F.desc("total_transactions"))
    )