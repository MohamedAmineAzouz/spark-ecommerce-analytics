from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rand, expr
import random

spark = SparkSession.builder \
    .appName("GenerateEcommerceData") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()


# Generate Customers Data
NUM_CUSTOMERS = 100_000

customers = spark.range(1, NUM_CUSTOMERS + 1).withColumnRenamed("id", "customer_id")

customers = customers.withColumn(
    "country",
    expr("""
        CASE 
            WHEN rand() < 0.3 THEN 'Morocco'
            WHEN rand() < 0.6 THEN 'France'
            WHEN rand() < 0.8 THEN 'Germany'
            ELSE 'USA'
        END
    """)
).withColumn(
    "signup_date",
    expr("date_sub(current_date(), cast(rand() * 1500 as int))")
)

customers.write.mode("overwrite").option("header", True) \
    .csv("data/raw/customers")


# Generate Products Data
NUM_PRODUCTS = 10_000

products = spark.range(1, NUM_PRODUCTS + 1).withColumnRenamed("id", "product_id")

products = products.withColumn(
    "category",
    expr("""
        CASE
            WHEN rand() < 0.25 THEN 'Electronics'
            WHEN rand() < 0.5 THEN 'Clothing'
            WHEN rand() < 0.75 THEN 'Home'
            ELSE 'Books'
        END
    """)
).withColumn(
    "price",
    (rand() * 500 + 5).cast("double")
).withColumn(
    "product_name",
    expr("concat('Product-', product_id)")
)

products.write.mode("overwrite").option("header", True) \
    .csv("data/raw/products")


# Generate Orders Data
NUM_ORDERS = 1_000_000

orders = spark.range(1, NUM_ORDERS + 1).withColumnRenamed("id", "order_id")

orders = orders.withColumn(
    "customer_id",
    (rand() * NUM_CUSTOMERS).cast("int") + 1
).withColumn(
    "order_date",
    expr("date_sub(current_date(), cast(rand() * 365 as int))")
).withColumn(
    "status",
    expr("""
        CASE
            WHEN rand() < 0.8 THEN 'COMPLETED'
            WHEN rand() < 0.9 THEN 'CANCELLED'
            ELSE 'RETURNED'
        END
    """)
)

orders.write.mode("overwrite").option("header", True) \
    .csv("data/raw/orders")



# Generate Order Items Data
NUM_ORDER_ITEMS = 3_000_000

order_items = spark.range(1, NUM_ORDER_ITEMS + 1)

order_items = order_items.withColumn(
    "order_id",
    (rand() * NUM_ORDERS).cast("int") + 1
).withColumn(
    "product_id",
    (rand() * NUM_PRODUCTS).cast("int") + 1
).withColumn(
    "quantity",
    (rand() * 5).cast("int") + 1
).withColumn(
    "price",
    (rand() * 500 + 5).cast("double")
).drop("id")

order_items.write.mode("overwrite").option("header", True) \
    .csv("data/raw/order_items")
