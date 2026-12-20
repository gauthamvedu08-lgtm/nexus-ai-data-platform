
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, when


# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"
SILVER_DIR = PROJECT_ROOT / "data" / "silver"


# Start Spark
spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Silver_Transformation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def clean_dataset(dataset_name, primary_key, categorical_columns=None,
                  numeric_rules=None):

    source_path = BRONZE_DIR / dataset_name
    target_path = SILVER_DIR / dataset_name

    # Read Bronze data
    df = spark.read.parquet(str(source_path))

    source_count = df.count()

    # Remove leading and trailing spaces from string columns.
    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(
                column_name,
                when(trim(col(column_name)) == "", None)
                .otherwise(trim(col(column_name)))
            )

    # Standardize categorical columns
    if categorical_columns:
        for column_name in categorical_columns:
            df = df.withColumn(
                column_name,
                upper(col(column_name))
            )

    # Remove records with missing primary keys
    df = df.filter(
        col(primary_key).isNotNull() &
        (trim(col(primary_key)) != "")
    )

    # Remove duplicate primary keys
    df = df.dropDuplicates([primary_key])

    # Apply numeric data-quality rules
    if numeric_rules:
        for column_name, rule in numeric_rules.items():
            df = df.filter(rule(col(column_name)))

    cleaned_count = df.count()

    # Write Silver data
    df.write.mode("overwrite").parquet(str(target_path))

    print(f"\nDataset: {dataset_name}")
    print(f"Bronze records: {source_count}")
    print(f"Silver records: {cleaned_count}")
    print(f"Records removed: {source_count - cleaned_count}")
    print(f"Silver location: {target_path}")
    print("----------------------------------------")


print("\n========== NEXUS AI SILVER TRANSFORMATION ==========")

# Customers
clean_dataset(
    "customers",
    "customer_id"
)

# Products
clean_dataset(
    "products",
    "product_id",
    categorical_columns=["category"],
    numeric_rules={
        "price": lambda c: c.isNotNull() & (c >= 0),
        "stock_quantity": lambda c: c.isNotNull() & (c >= 0)
    }
)

# Orders
clean_dataset(
    "orders",
    "order_id",
    categorical_columns=["order_status"],
    numeric_rules={
        "quantity": lambda c: c.isNotNull() & (c > 0),
        "unit_price": lambda c: c.isNotNull() & (c >= 0),
        "total_amount": lambda c: c.isNotNull() & (c >= 0)
    }
)

# Payments
clean_dataset(
    "payments",
    "payment_id",
    categorical_columns=["payment_method", "payment_status"],
    numeric_rules={
        "payment_amount": lambda c: c.isNotNull() & (c >= 0)
    }
)

print("\nSILVER TRANSFORMATION COMPLETED SUCCESSFULLY!")

spark.stop()
