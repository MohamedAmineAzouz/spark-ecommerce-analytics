from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("EcommerceAnalyticsSQL") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

df = spark.read.csv("data/processed/full_data", header=True, inferSchema=True)

# Register temp view
df.createOrReplaceTempView("ecommerce")


#KPI #1 – Total Revenue (SQL)
total_revenue = spark.sql("""
    SELECT 
        SUM(item_price) AS total_revenue
    FROM ecommerce
""")

total_revenue.show()


# KPI #2 – Revenue by Country (SQL)
revenue_by_country = spark.sql("""
    SELECT 
        country, 
        SUM(item_price) AS total_revenue
    FROM ecommerce
    GROUP BY country
    ORDER BY total_revenue DESC
""")
revenue_by_country.show()

#KPI #3 – Revenue by Category (SQL)
revenue_by_category = spark.sql("""
    SELECT 
        category, 
        SUM(item_price) AS total_revenue
    FROM ecommerce
    GROUP BY category
    ORDER BY total_revenue DESC
""")
revenue_by_category.show()


#KPI #4 – Monthly Sales Trend (SQL)
monthly_sales = spark.sql("""
    SELECT 
        YEAR(order_date) AS year, 
        MONTH(order_date) AS month, 
        SUM(item_price) AS monthly_revenue
    FROM ecommerce
    GROUP BY year, month
    ORDER BY year, month
""")

monthly_sales.show()


#KPI #5 – Top 10 Customers by Revenue (SQL)
top_customers = spark.sql("""
    SELECT 
        customer_id, 
        SUM(item_price) AS total_spent
    FROM ecommerce
    GROUP BY customer_id
    ORDER BY total_spent DESC
    LIMIT 10
""")
top_customers.show()


#KPI #6 – Top 10 Products by Revenue (SQL)
top_products = spark.sql("""
    SELECT 
        product_name, 
        SUM(item_price) AS total_revenue
    FROM ecommerce
    GROUP BY product_name
    ORDER BY total_revenue DESC
    LIMIT 10
""")

top_products.show()


total_revenue.write.mode("overwrite").option("header", True).csv("outputs/sql_total_revenue")
revenue_by_country.write.mode("overwrite").option("header", True).csv("outputs/sql_revenue_by_country")
revenue_by_category.write.mode("overwrite").option("header", True).csv("outputs/sql_revenue_by_category")
monthly_sales.write.mode("overwrite").option("header", True).csv("outputs/sql_monthly_sales")
top_customers.write.mode("overwrite").option("header", True).csv("outputs/sql_top_customers")
top_products.write.mode("overwrite").option("header", True).csv("outputs/sql_top_products")
