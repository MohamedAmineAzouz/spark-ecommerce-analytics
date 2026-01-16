from spark_session import create_spark_session

spark = create_spark_session()

customers = spark.read.option("header", True).csv("data/raw/customers")
products = spark.read.option("header", True).csv("data/raw/products")
orders = spark.read.option("header", True).csv("data/raw/orders")
order_items = spark.read.option("header", True).csv("data/raw/order_items")


customers.printSchema()
orders.printSchema()
products.printSchema()
order_items.printSchema()



