
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"

spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Data_Quality_Monitor")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

quality_issues = []


def check_dataset(dataset_name, primary_key):
    path = SILVER_DIR / dataset_name
    df = spark.read.parquet(str(path))

    total_records = df.count()

    # Check missing primary keys
    null_keys = df.filter(
        col(primary_key).isNull()
    ).count()

    # Check duplicate primary keys
    duplicate_keys = (
        df.groupBy(primary_key)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    quality_issues.append({
        "dataset": dataset_name,
        "total_records": total_records,
        "null_primary_keys": null_keys,
        "duplicate_primary_keys": duplicate_keys
    })


print("\n========== NEXUS AI DATA QUALITY MONITOR ==========\n")

check_dataset("customers", "customer_id")
check_dataset("products", "product_id")
check_dataset("orders", "order_id")
check_dataset("payments", "payment_id")

for result in quality_issues:
    print(f"\nDataset: {result['dataset']}")
    print(f"Total records: {result['total_records']}")
    print(f"Null primary keys: {result['null_primary_keys']}")
    print(f"Duplicate primary keys: {result['duplicate_primary_keys']}")

total_issues = sum(
    result["null_primary_keys"] + result["duplicate_primary_keys"]
    for result in quality_issues
)

print("\n----------------------------------------")
print(f"TOTAL DATA QUALITY ISSUES: {total_issues}")

if total_issues == 0:
    print("DATA QUALITY STATUS: PASSED")
else:
    print("DATA QUALITY STATUS: FAILED")

spark.stop()
