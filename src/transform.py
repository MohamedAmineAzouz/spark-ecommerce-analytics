from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, to_date

def create_spark_session():
    return SparkSession.builder \
        .appName("EcommerceETL") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()



spark = create_spark_session()

customers = spark.read.option("header", True).csv("data/raw/customers")
products = spark.read.option("header", True).csv("data/raw/products")
orders = spark.read.option("header", True).csv("data/raw/orders")
order_items = spark.read.option("header", True).csv("data/raw/order_items")


# Customers
customers = customers.withColumn("customer_id", col("customer_id").cast("int")) \
                     .withColumn("signup_date", to_date(col("signup_date"))) \
                     .filter(col("customer_id").isNotNull())

# Products
products = products.withColumn("product_id", col("product_id").cast("int")) \
                   .withColumn("price", col("price").cast("double")) \
                   .withColumnRenamed("price", "product_price") \
                   .filter(col("product_id").isNotNull())

# Orders
orders = orders.withColumn("order_id", col("order_id").cast("int")) \
               .withColumn("customer_id", col("customer_id").cast("int")) \
               .withColumn("order_date", to_date(col("order_date"))) \
               .filter((col("order_id").isNotNull()) & (col("customer_id").isNotNull()))

# Order Items
order_items = order_items.withColumn("order_id", col("order_id").cast("int")) \
                         .withColumn("product_id", col("product_id").cast("int")) \
                         .withColumn("quantity", col("quantity").cast("int")) \
                         .withColumn("price", col("price").cast("double")) \
                         .withColumnRenamed("price", "item_price") \
                         .filter(col("order_id").isNotNull())

# Join order_items with orders
orders_with_items = order_items.join(orders, "order_id", "inner")

# Join with products
orders_with_products = orders_with_items.join(products, "product_id", "inner")

# Join with customers
full_data = orders_with_products.join(customers, "customer_id", "inner")

full_data.printSchema()
full_data.show(5)


full_data = full_data.filter(col("status") == "COMPLETED")


full_data.write.mode("overwrite").option("header", True).csv("data/processed/full_data")


# Total revenue
full_data.withColumn("total_price", col("quantity") * col("item_price")) \
         .groupBy() \
         .sum("total_price") \
         .show()

# Top 5 products by quantity
full_data.groupBy("product_name") \
         .sum("quantity") \
         .orderBy(col("sum(quantity)").desc()) \
         .show(5)


