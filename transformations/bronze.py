# BRONZE — Ingestion brute des CSV

from pyspark import pipelines as dp

VOLUME_PATH = "/Volumes/workspace/default/ecom-analytiq"

@dp.table(name="bronze_customers")
def bronze_customers():
    return spark.read.csv(
        f"{VOLUME_PATH}/df_Customers.csv",
        header=True, inferSchema=True
    )

@dp.table(name="bronze_orders")
def bronze_orders():
    return spark.read.csv(
        f"{VOLUME_PATH}/df_Orders.csv",
        header=True, inferSchema=True
    )

@dp.table(name="bronze_order_items")
def bronze_order_items():
    return spark.read.csv(
        f"{VOLUME_PATH}/df_OrderItems.csv",
        header=True, inferSchema=True
    )

@dp.table(name="bronze_payments")
def bronze_payments():
    return spark.read.csv(
        f"{VOLUME_PATH}/df_Payments.csv",
        header=True, inferSchema=True
    )

@dp.table(name="bronze_products")
def bronze_products():
    return spark.read.csv(
        f"{VOLUME_PATH}/df_Products.csv",
        header=True, inferSchema=True
    )