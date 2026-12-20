
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    sum,
    avg,
    round,
    when,
    col,
    date_format
)

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"

# Start Spark
spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Sales_Analytics")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read Silver orders
orders = spark.read.parquet(
    str(SILVER_DIR / "orders")
)

# 1. Overall sales summary
sales_summary = orders.agg(
    count("order_id").alias("total_orders"),

    round(
        sum(
            when(
                col("order_status") != "CANCELLED",
                col("total_amount")
            ).otherwise(0)
        ),
        2
    ).alias("total_sales"),

    round(
        sum(
            when(
                col("order_status") == "DELIVERED",
                col("total_amount")
            ).otherwise(0)
        ),
        2
    ).alias("delivered_sales"),

    sum(
        when(col("order_status") == "CANCELLED", 1).otherwise(0)
    ).alias("cancelled_orders"),

    round(
        avg(
            when(
                col("order_status") != "CANCELLED",
                col("total_amount")
            )
        ),
        2
    ).alias("average_order_value")
)

# 2. Monthly revenue
monthly_revenue = (
    orders
    .withColumn(
        "order_month",
        date_format(col("order_date"), "yyyy-MM")
    )
    .groupBy("order_month")
    .agg(
        count("order_id").alias("total_orders"),

        round(
            sum(
                when(
                    col("order_status") != "CANCELLED",
                    col("total_amount")
                ).otherwise(0)
            ),
            2
        ).alias("monthly_revenue")
    )
    .orderBy("order_month")
)

# 3. Order status distribution
order_status_distribution = (
    orders
    .groupBy("order_status")
    .agg(
        count("order_id").alias("total_orders")
    )
    .orderBy(col("total_orders").desc())
)

# Display results
print("\n========== NEXUS AI SALES SUMMARY ==========\n")
sales_summary.show(truncate=False)

print("\n========== MONTHLY REVENUE ==========\n")
monthly_revenue.show(truncate=False)

print("\n========== ORDER STATUS DISTRIBUTION ==========\n")
order_status_distribution.show(truncate=False)

# Save Gold datasets
sales_summary.write.mode("overwrite").parquet(
    str(GOLD_DIR / "sales_summary")
)

monthly_revenue.write.mode("overwrite").parquet(
    str(GOLD_DIR / "monthly_revenue")
)

order_status_distribution.write.mode("overwrite").parquet(
    str(GOLD_DIR / "order_status_distribution")
)

print("\nSALES ANALYTICS OUTPUTS SAVED SUCCESSFULLY!")

spark.stop()
