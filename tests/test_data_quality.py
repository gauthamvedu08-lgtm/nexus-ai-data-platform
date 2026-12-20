
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"


def test_silver_datasets_exist():
    for dataset in ["customers", "products", "orders", "payments"]:
        assert (SILVER_DIR / dataset).exists()


def test_customer_primary_key():
    spark = SparkSession.builder.appName("NEXUS_Customer").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(str(SILVER_DIR / "customers"))

    assert df.filter(col("customer_id").isNull()).count() == 0
    assert df.groupBy("customer_id").count().filter(col("count") > 1).count() == 0

    spark.stop()


def test_order_primary_key():
    spark = SparkSession.builder.appName("NEXUS_Orders").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(str(SILVER_DIR / "orders"))

    assert df.filter(col("order_id").isNull()).count() == 0
    assert df.groupBy("order_id").count().filter(col("count") > 1).count() == 0

    spark.stop()


def test_payment_primary_key():
    spark = SparkSession.builder.appName("NEXUS_Payments").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(str(SILVER_DIR / "payments"))

    assert df.filter(col("payment_id").isNull()).count() == 0
    assert df.groupBy("payment_id").count().filter(col("count") > 1).count() == 0

    spark.stop()


def test_product_primary_key():
    spark = SparkSession.builder.appName("NEXUS_Products").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(str(SILVER_DIR / "products"))

    assert df.filter(col("product_id").isNull()).count() == 0
    assert df.groupBy("product_id").count().filter(col("count") > 1).count() == 0

    spark.stop()


def test_orders_have_valid_customers():
    spark = SparkSession.builder.appName("NEXUS_Customer_FK").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    orders = spark.read.parquet(str(SILVER_DIR / "orders"))
    customers = spark.read.parquet(str(SILVER_DIR / "customers"))

    invalid_orders = orders.join(
        customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )

    assert invalid_orders.count() == 0

    spark.stop()
def test_orders_have_valid_products():
    spark = (
        SparkSession.builder
        .appName("NEXUS_Product_FK")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    orders = spark.read.parquet(str(SILVER_DIR / "orders"))
    products = spark.read.parquet(str(SILVER_DIR / "products"))

    invalid_orders = orders.join(
        products.select("product_id"),
        on="product_id",
        how="left_anti"
    )

    assert invalid_orders.count() == 0

    spark.stop()
def test_payments_have_valid_orders():
    spark = (
        SparkSession.builder
        .appName("NEXUS_Payment_FK")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    payments = spark.read.parquet(str(SILVER_DIR / "payments"))
    orders = spark.read.parquet(str(SILVER_DIR / "orders"))

    invalid_payments = payments.join(
        orders.select("order_id"),
        on="order_id",
        how="left_anti"
    )

    assert invalid_payments.count() == 0

    spark.stop()

