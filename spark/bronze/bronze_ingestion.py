
from pathlib import Path
from pyspark.sql import SparkSession

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SOURCE_DIR = PROJECT_ROOT / "data-generator" / "output"
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"

# Create Spark session
spark = (
    SparkSession.builder
    .appName("NEXUS_AI_Bronze_Ingestion")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
# Datasets to ingest
datasets = [
    "customers",
    "products",
    "orders",
    "payments"
]

print("\n========== NEXUS AI BRONZE INGESTION ==========\n")

for dataset in datasets:

    source_file = SOURCE_DIR / f"{dataset}.csv"
    target_dir = BRONZE_DIR / dataset

    # Read raw CSV data
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(source_file))
    )

    # Write raw data as Parquet
    df.write.mode("overwrite").parquet(str(target_dir))

    print(f"Dataset: {dataset}")
    print(f"Records: {df.count()}")
    print(f"Bronze location: {target_dir}")
    print("----------------------------------------")

print("\nBRONZE INGESTION COMPLETED SUCCESSFULLY!")

spark.stop()
