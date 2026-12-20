
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    avg,
    round,
    when
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"

spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Daily_Revenue")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read Silver orders
orders = spark.read.parquet(str(SILVER_DIR / "orders"))

# Calculate daily business metrics
daily_revenue = (
    orders
    .groupBy("order_date")
    .agg(
        count("order_id").alias("total_orders"),

        spark_sum(
            when(
                col("order_status") != "CANCELLED",
                col("total_amount")
            ).otherwise(0)
        ).alias("revenue"),

       round(
    avg(
        when(
            col("order_status") != "CANCELLED",
            col("total_amount")
        )
    ),
    2
).alias("average_order_value"),

        spark_sum(
            when(col("order_status") == "DELIVERED", 1).otherwise(0)
        ).alias("delivered_orders"),

        spark_sum(
            when(col("order_status") == "CANCELLED", 1).otherwise(0)
        ).alias("cancelled_orders")
    )
    .withColumn("revenue", round(col("revenue"), 2))
    .orderBy("order_date")
)

print("\n========== NEXUS AI DAILY REVENUE ==========\n")

daily_revenue.show(20, truncate=False)

# Save Gold dataset
target_path = GOLD_DIR / "daily_revenue"

daily_revenue.write.mode("overwrite").parquet(str(target_path))

print(f"\nGold output saved: {target_path}")
print("\nDAILY REVENUE ANALYTICS COMPLETED!")

spark.stop()
