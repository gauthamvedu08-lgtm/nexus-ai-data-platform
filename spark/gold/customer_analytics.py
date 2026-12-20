
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    sum,
    avg,
    round,
    when,
    col
)

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"

# Start Spark
spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Customer_Analytics")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read Silver datasets
orders = spark.read.parquet(str(SILVER_DIR / "orders"))
customers = spark.read.parquet(str(SILVER_DIR / "customers"))

# Join orders and customers
joined_data = orders.join(
    customers,
    on="customer_id",
    how="inner"
)

# Calculate customer performance
customer_analytics = (
    joined_data
    .groupBy(
        "customer_id",
        "first_name",
        "last_name",
        "city"
    )
    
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
        ).alias("total_spending"),

        round(
            avg(
                when(
                    col("order_status") != "CANCELLED",
                    col("total_amount")
                )
            ),
            2
        ).alias("average_order_value"),

        sum(
            when(col("order_status") == "DELIVERED", 1).otherwise(0)
        ).alias("delivered_orders"),

        sum(
            when(col("order_status") == "CANCELLED", 1).otherwise(0)
        ).alias("cancelled_orders")
    )
    .orderBy(col("total_spending").desc())

        
)

# Display results
print("\n========== NEXUS AI CUSTOMER ANALYTICS ==========\n")

customer_analytics.show(20, truncate=False)

# Save Gold dataset
target_path = GOLD_DIR / "customer_analytics"

customer_analytics.write.mode("overwrite").parquet(str(target_path))

print(f"\nGold output saved: {target_path}")
print("\nCUSTOMER ANALYTICS COMPLETED!")

spark.stop()
