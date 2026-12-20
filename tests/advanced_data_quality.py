
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"

# Start Spark
spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Advanced_Data_Quality")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read Silver datasets
customers = spark.read.parquet(str(SILVER_DIR / "customers"))
products = spark.read.parquet(str(SILVER_DIR / "products"))
orders = spark.read.parquet(str(SILVER_DIR / "orders"))
payments = spark.read.parquet(str(SILVER_DIR / "payments"))

quality_results = []


def record_check(check_name, issue_count):
    status = "PASSED" if issue_count == 0 else "FAILED"

    quality_results.append({
        "check": check_name,
        "issues": issue_count,
        "status": status
    })


# 1. Validate order customer IDs
invalid_customers = (
    orders
    .join(
        customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )
    .count()
)

record_check("Orders with invalid customer IDs", invalid_customers)


# 2. Validate order product IDs
invalid_products = (
    orders
    .join(
        products.select("product_id"),
        on="product_id",
        how="left_anti"
    )
    .count()
)

record_check("Orders with invalid product IDs", invalid_products)


# 3. Validate payment order IDs
invalid_payment_orders = (
    payments
    .join(
        orders.select("order_id"),
        on="order_id",
        how="left_anti"
    )
    .count()
)

record_check("Payments with invalid order IDs", invalid_payment_orders)


# 4. Check null business columns
null_order_values = orders.filter(
    col("customer_id").isNull() |
    col("product_id").isNull() |
    col("quantity").isNull() |
    col("total_amount").isNull() |
    col("order_date").isNull() |
    col("order_status").isNull()
).count()

record_check("Orders with null business fields", null_order_values)


# 5. Check invalid order amounts and quantities
invalid_order_values = orders.filter(
    (col("quantity") <= 0) |
    (col("unit_price") < 0) |
    (col("total_amount") < 0)
).count()

record_check("Orders with invalid numeric values", invalid_order_values)


# 6. Check invalid payment amounts
invalid_payment_values = payments.filter(
    col("payment_amount").isNull() |
    (col("payment_amount") < 0)
).count()

record_check("Payments with invalid amounts", invalid_payment_values)


# Display report
print("\n========== NEXUS AI ADVANCED DATA QUALITY REPORT ==========\n")

for result in quality_results:
    print(f"Check: {result['check']}")
    print(f"Issues: {result['issues']}")
    print(f"Status: {result['status']}")
    print("----------------------------------------")

total_issues = sum(result["issues"] for result in quality_results)

failed_checks = sum(
    1 for result in quality_results
    if result["status"] == "FAILED"
)

print(f"\nTotal issues: {total_issues}")
print(f"Failed checks: {failed_checks}")

if total_issues == 0:
    print("\nOVERALL DATA QUALITY: PASSED")
else:
    print("\nOVERALL DATA QUALITY: FAILED")

spark.stop()
