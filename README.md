# 📊 Spark E-commerce Analytics (PySpark & Spark SQL)
## 🚀 Project Overview

- This project is an end-to-end Big Data analytics pipeline built using Apache Spark and PySpark.
It simulates a real-world e-commerce analytics platform capable of:

    - Handling millions of records

    - Performing ETL (Extract, Transform, Load)

    - Generating business KPIs using both DataFrame APIs and Spark SQL

    - Performing customer segmentation using Spark MLlib

    - Visualizing insights with Matplotlib

- The project is designed to showcase full-stack data engineering skills and basic data science capabilities.

## 🛠️ Technologies Used
- Apache Spark
- PySpark
- Spark SQL
- Spark MLlib (Machine Learning)
- Python
- Parquet & CSV file formats
- Matplotlib (for visualization)

## 📁 Project Structure
```graphsql
spark-ecommerce-analytics/
│
├── data/
│   ├── raw/                # Generated raw CSV datasets
│   └── processed/          # Cleaned & joined Parquet data
│
├── src/
│   ├── generate_data.py         # Generate large-scale datasets
│   ├── transform.py             # Data cleaning & joins (ETL)
│   ├── analytics.py             # KPIs using PySpark DataFrames
│   ├── analytics_sql.py         # KPIs using Spark SQL
│   ├── customer_segmentation.py # Customer segmentation using MLlib
│   └── visualize_segments.py    # Visualizations of customer segments
│
├── outputs/
│   ├── total_revenue/
│   ├── revenue_by_country/
│   ├── revenue_by_category/
│   ├── monthly_sales/
│   ├── top_customers/
│   ├── top_products/
│   ├── sql_total_revenue/
│   ├── sql_revenue_by_country/
│   ├── sql_revenue_by_category/
│   ├── sql_monthly_sales/
│   ├── sql_top_customers/
│   ├── sql_top_products/
│   └── customer_segments/
│       ├── segment_distribution.png
│       ├── avg_spending_per_segment.png
│       └── segments_scatter.png
│
└── README.md
```

## 📦 Data sets
- **Customers**: 100,000 records with customer demographics.
- **Products**: 10,000 records with product details.
- **Orders**: 1,000,000 records with order metadata.
- **Order Items**: 3,000,000 records with individual order items.

## 🔄 ETL Pipeline
- Data Generation
    - Synthetic but realistic data generation
    - Randomized dates, prices, quantities, and regions
    - Written as CSV

- Data Transformation
    - Schema casting
    - Null filtering
    - Column renaming to avoid conflicts
    - Fact & dimension table joins
    - Revenue calculation

- Analytics
    - Implemented using:
        - PySpark DataFrame API
        - Spark SQL
    - Results stored as CSV files in the outputs/ directory.

- Customer Segmentation:
    - Uses Spark MLlib KMeans clustering
    - Features: total_spent, order_count, avg_order_value
    - Segments customers into groups: VIP, frequent buyers, low engagement, new customers

- Visualization:
    - Charts generated with Matplotlib
    - Includes:
        - Segment distribution
        - Average spending per segment
        - Scatter plot of total_spent vs order_count

## 📈 Business KPIs Implemented
- Each KPI is implemented twice:
    - Using PySpark DataFrames
    - Using Spark SQL

- The KPIs include:
    - Total Revenue
    - Revenue by Country
    - Revenue by Product Category
    - Monthly Sales Trend
    - Top 10 Customers by Revenue
    - Top 10 Products by Revenue


## 📊 Customer Segmentation
- Algorithm: KMeans (MLlib)
- Segments: 4 clusters (can be adjusted)
- Insight: Identify VIP, frequent, occasional, and low-value customers
- Visualizations: Bar charts and scatter plots showing customer behavior


## 📊 How to Run the Project
1. **Clone the Repository**:
    ```bash
    git clone https://github.com/MohamedAmineAzouz/spark-ecommerce-analytics.git
    cd spark-ecommerce-analytics
    ```

2. **Set Up Spark Environment**:
    - Ensure Apache Spark is installed and configured.
    - Set `SPARK_HOME` and add `bin` to your `PATH`.

3. **Run Data Generation**:
    ```bash
    python src/generate_data.py
    ```

4. **Run Data Transformation (ETL)**:
    ```bash
    python src/transform.py
    ```

5. **Run Analytics using PySpark DataFrames**:
    ```bash
    python src/analytics.py
    ```

6. **Run Analytics using Spark SQL**:
    ```bash
    python src/analytics_sql.py
    ```

7. **Run Customer Segmentation**:
    ```bash
    python src/customer_segmentation.py
    ```

8. **Run Visualizations**:
    ```bash
    python src/visualize_segments.py
    ```

## 🚀 Project Highlights
- End-to-end Big Data pipeline with PySpark
- Data cleaning, transformation, and joins
- KPI generation using both DataFrames and Spark SQL
- Customer segmentation with MLlib
- Visual storytelling with charts
- Scalable to millions of records
