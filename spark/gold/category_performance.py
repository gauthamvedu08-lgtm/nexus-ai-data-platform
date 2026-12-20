from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum,
    countDistinct,
    round,
    avg,
    col
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"

spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Category_Performance")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read Silver datasets
orders = spark.read.parquet(str(SILVER_DIR / "orders"))
products = spark.read.parquet(str(SILVER_DIR / "products"))

# Join orders and products
joined_data = orders.join(
    products,
    on="product_id",
    how="inner"
)

# Calculate category performance
category_performance = (
    joined_data
    .groupBy("category")
    .agg(
        countDistinct("order_id").alias("total_orders"),
        sum("quantity").alias("total_units_sold"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("unit_price"), 2).alias("average_selling_price")
    )
    .orderBy(col("total_revenue").desc())
)

print("\n========== NEXUS AI CATEGORY PERFORMANCE ==========\n")

category_performance.show(truncate=False)

# Save Gold dataset
target_path = GOLD_DIR / "category_performance"

category_performance.write.mode("overwrite").parquet(str(target_path))

print(f"\nGold output saved: {target_path}")
print("\nCATEGORY PERFORMANCE ANALYTICS COMPLETED!")

spark.stop()