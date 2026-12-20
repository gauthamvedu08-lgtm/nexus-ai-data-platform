
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    sum,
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
    .appName("NEXUS_AI_Payment_Analytics")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read Silver payments
payments = spark.read.parquet(
    str(SILVER_DIR / "payments")
)

# Overall payment analytics
payment_summary = payments.agg(
    count("payment_id").alias("total_payments"),

    sum(
        when(col("payment_status") == "SUCCESS", 1).otherwise(0)
    ).alias("successful_payments"),

    sum(
        when(col("payment_status") == "FAILED", 1).otherwise(0)
    ).alias("failed_payments"),

    sum(
        when(col("payment_status") == "PENDING", 1).otherwise(0)
    ).alias("pending_payments"),

    sum(
        when(col("payment_status") == "REFUNDED", 1).otherwise(0)
    ).alias("refunded_payments"),

    round(
        sum(
            when(
                col("payment_status") == "SUCCESS",
                col("payment_amount")
            ).otherwise(0)
        ),
        2
    ).alias("successful_payment_amount"),

    round(
        sum(
            when(
                col("payment_status") == "REFUNDED",
                col("payment_amount")
            ).otherwise(0)
        ),
        2
    ).alias("refunded_payment_amount"),

    round(
        sum(
            when(
                col("payment_status") == "SUCCESS",
                col("payment_amount")
            ).otherwise(0)
        ) -
        sum(
            when(
                col("payment_status") == "REFUNDED",
                col("payment_amount")
            ).otherwise(0)
        ),
        2
    ).alias("net_payment_amount")
)

# Payment method analytics
payment_method_analytics = (
    payments
    .groupBy("payment_method")
    .agg(
        count("payment_id").alias("total_payments"),

        sum(
            when(col("payment_status") == "SUCCESS", 1).otherwise(0)
        ).alias("successful_payments"),

        sum(
            when(col("payment_status") == "FAILED", 1).otherwise(0)
        ).alias("failed_payments"),

        sum(
            when(col("payment_status") == "PENDING", 1).otherwise(0)
        ).alias("pending_payments"),

        sum(
            when(col("payment_status") == "REFUNDED", 1).otherwise(0)
        ).alias("refunded_payments"),

        round(
            sum(
                when(
                    col("payment_status") == "SUCCESS",
                    col("payment_amount")
                ).otherwise(0)
            ),
            2
        ).alias("successful_payment_amount"),

        round(
            sum(
                when(
                    col("payment_status") == "REFUNDED",
                    col("payment_amount")
                ).otherwise(0)
            ),
            2
        ).alias("refunded_payment_amount")
    )
    .orderBy(col("successful_payment_amount").desc())
)

# Display results
print("\n========== NEXUS AI PAYMENT SUMMARY ==========\n")
payment_summary.show(truncate=False)

print("\n========== PAYMENT METHOD ANALYTICS ==========\n")
payment_method_analytics.show(truncate=False)

# Save Gold datasets
summary_path = GOLD_DIR / "payment_summary"
method_path = GOLD_DIR / "payment_method_analytics"

payment_summary.write.mode("overwrite").parquet(str(summary_path))

payment_method_analytics.write.mode("overwrite").parquet(
    str(method_path)
)

print(f"\nPayment summary saved: {summary_path}")
print(f"Payment method analytics saved: {method_path}")

print("\nPAYMENT ANALYTICS COMPLETED!")

spark.stop()
