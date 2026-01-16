from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, count, avg
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans

spark = SparkSession.builder \
    .appName("Customer Segmentation - MLlib") \
    .getOrCreate()

# Load processed dataset
df = spark.read.csv("data/processed/full_data", header=True, inferSchema=True)

# ---------------------------------------
# 1️⃣ Aggregate customer-level features
# ---------------------------------------
customer_features = (
    df.groupBy("customer_id")
      .agg(
          sum("item_price").alias("total_spent"),
          count("order_id").alias("order_count"),
          avg("item_price").alias("avg_order_value")
      )
)

# ---------------------------------------
# 2️⃣ Assemble features
# ---------------------------------------
assembler = VectorAssembler(
    inputCols=["total_spent", "order_count", "avg_order_value"],
    outputCol="features"
)

assembled_df = assembler.transform(customer_features)

# ---------------------------------------
# 3️⃣ Feature scaling
# ---------------------------------------
scaler = StandardScaler(
    inputCol="features",
    outputCol="scaled_features",
    withMean=True,
    withStd=True
)

scaler_model = scaler.fit(assembled_df)
scaled_df = scaler_model.transform(assembled_df)

# ---------------------------------------
# 4️⃣ K-Means clustering
# ---------------------------------------
kmeans = KMeans(
    k=4,
    seed=42,
    featuresCol="scaled_features",
    predictionCol="segment"
)

model = kmeans.fit(scaled_df)
segmented_df = model.transform(scaled_df)

# ---------------------------------------
# 5️⃣ Save results
# ---------------------------------------
segmented_df.select(
    "customer_id",
    "total_spent",
    "order_count",
    "avg_order_value",
    "segment"
).write.mode("overwrite").option("header", True).csv(
    "outputs/customer_segments"
)


spark.stop()
