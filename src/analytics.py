from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, countDistinct, month, year, desc

spark = SparkSession.builder \
    .appName("EcommerceAnalytics") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()



df = spark.read.csv("data/processed/full_data" , header=True, inferSchema=True)
df.printSchema()


#KPI #1 – Total Revenue
total_revenue = df.groupBy() \
    .sum("item_price") \
    .withColumnRenamed("sum(item_price)", "total_revenue")

total_revenue.show()

#KPI #2 – Revenue by Country
revenue_by_country = df.groupBy("country") \
    .sum("item_price") \
    .withColumnRenamed("sum(item_price)", "total_revenue") \
    .orderBy(desc("total_revenue"))

revenue_by_country.show()

#KPI #3 – Revenue by Category
revenue_by_category = df.groupBy("category") \
    .sum("item_price") \
    .withColumnRenamed("sum(item_price)", "total_revenue") \
    .orderBy(desc("total_revenue"))

revenue_by_category.show()

#KPI #4 – Monthly Sales Trend
monthly_sales = df.withColumn("year", year("order_date")) \
    .withColumn("month", month("order_date")) \
    .groupBy("year", "month") \
    .sum("item_price") \
    .withColumnRenamed("sum(item_price)", "monthly_revenue") \
    .orderBy("year", "month")

monthly_sales.show()

#KPI #5 – Top 10 Customers by Revenue
top_customers = df.groupBy("customer_id") \
    .sum("item_price") \
    .withColumnRenamed("sum(item_price)", "total_spent") \
    .orderBy(desc("total_spent")) \
    .limit(10)

top_customers.show()

#KPI #6 – Top 10 Products by Revenue
top_products = df.groupBy("product_name") \
    .sum("item_price") \
    .withColumnRenamed("sum(item_price)", "total_revenue") \
    .orderBy(desc("total_revenue")) \
    .limit(10)

top_products.show()



total_revenue.write.mode("overwrite").option("header", True).csv("outputs/total_revenue")
revenue_by_country.write.mode("overwrite").option("header", True).csv("outputs/revenue_by_country")
revenue_by_category.write.mode("overwrite").option("header", True).csv("outputs/revenue_by_category")
monthly_sales.write.mode("overwrite").option("header", True).csv("outputs/monthly_sales")
top_customers.write.mode("overwrite").option("header", True).csv("outputs/top_customers")
top_products.write.mode("overwrite").option("header", True).csv("outputs/top_products")
