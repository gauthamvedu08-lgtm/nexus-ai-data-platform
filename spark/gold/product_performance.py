from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum,
    countDistinct,
    round,
    avg
)

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"

# Start Spark
spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Product_Performance")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read Silver datasets
orders = spark.read.parquet(str(SILVER_DIR / "orders"))
products = spark.read.parquet(str(SILVER_DIR / "products"))

# Join orders with product details
product_orders = orders.join(
    products,
    on="product_id",
    how="inner"
)

# Calculate product performance
product_performance = (
    product_orders
    .groupBy("product_id", "product_name", "category")
    .agg(
        sum("quantity").alias("total_units_sold"),
        countDistinct("order_id").alias("total_orders"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("unit_price"), 2).alias("average_selling_price")
    )
    .orderBy(col("total_revenue").desc())
)

# Display results
print("\n========== NEXUS AI PRODUCT PERFORMANCE ==========\n")

product_performance.show(20, truncate=False)

# Save Gold dataset
target_path = GOLD_DIR / "product_performance"

product_performance.write.mode("overwrite").parquet(str(target_path))

print(f"\nGold output saved: {target_path}")
print("\nPRODUCT PERFORMANCE ANALYTICS COMPLETED!")

spark.stop()