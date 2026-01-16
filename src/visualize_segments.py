import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession

# --------------------------------------
# 1️⃣ Load customer segmentation data
# --------------------------------------
spark = SparkSession.builder.appName("CustomerSegmentsViz").getOrCreate()

seg_df = spark.read.csv("outputs/customer_segments", header=True, inferSchema=True)
# Convert to pandas for plotting (small dataset)
pdf = seg_df.toPandas()

# --------------------------------------
# 2️⃣ Segment distribution
# --------------------------------------
plt.figure(figsize=(8,6))
pdf['segment'].value_counts().sort_index().plot(kind='bar', color='skyblue')
plt.title("Customer Segment Distribution")
plt.xlabel("Segment")
plt.ylabel("Number of Customers")
plt.xticks(rotation=0)
plt.tight_layout()
plt.savefig("outputs/segment_distribution.png")
plt.show()

# --------------------------------------
# 3️⃣ Average spending per segment
# --------------------------------------
plt.figure(figsize=(8,6))
pdf.groupby('segment')['total_spent'].mean().plot(kind='bar', color='orange')
plt.title("Average Spending per Segment")
plt.xlabel("Segment")
plt.ylabel("Average Total Spent")
plt.xticks(rotation=0)
plt.tight_layout()
plt.savefig("outputs/avg_spending_per_segment.png")
plt.show()

# --------------------------------------
# 4️⃣ Scatter plot: total spent vs order count
# --------------------------------------
plt.figure(figsize=(10,6))
for seg in sorted(pdf['segment'].unique()):
    subset = pdf[pdf['segment']==seg]
    plt.scatter(subset['order_count'], subset['total_spent'], label=f'Segment {seg}', alpha=0.6)

plt.title("Customer Segments: Total Spent vs Order Count")
plt.xlabel("Order Count")
plt.ylabel("Total Spent")
plt.legend()
plt.tight_layout()
plt.savefig("outputs/segments_scatter.png")
plt.show()

spark.stop()
