"""Ingestion layer: read multi-format feeds with explicit schemas."""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType, LongType
)


def get_customers_schema():
    """Explicit schema for customers.csv."""
    return StructType([
        StructField("customer_id", StringType(), False),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("created_at", TimestampType(), True),
    ])


def get_products_schema():
    """Explicit schema for products.csv."""
    return StructType([
        StructField("product_id", StringType(), False),
        StructField("name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("unit_price", StringType(), True),  # String to catch malformed values
    ])


def get_orders_schema():
    """Explicit schema for orders.csv."""
    return StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", StringType(), True),  # String to catch negative values
        StructField("unit_price", StringType(), True),
        StructField("order_date", TimestampType(), True),
    ])


def get_web_events_schema():
    """Explicit schema for web_events.jsonl."""
    return StructType([
        StructField("event_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_date", TimestampType(), True),
        StructField("properties", StructType([
            StructField("device", StringType(), True),
            StructField("page", StringType(), True),
            StructField("referrer", StringType(), True),
        ]), True),
    ])


def ingest_customers(spark: SparkSession, path: str) -> DataFrame:
    """Read customers CSV with explicit schema."""
    return spark.read \
        .schema(get_customers_schema()) \
        .option("header", "true") \
        .option("mode", "PERMISSIVE") \
        .csv(f"{path}/customers.csv")


def ingest_products(spark: SparkSession, path: str) -> DataFrame:
    """Read products CSV with explicit schema."""
    return spark.read \
        .schema(get_products_schema()) \
        .option("header", "true") \
        .option("mode", "PERMISSIVE") \
        .csv(f"{path}/products.csv")


def ingest_orders(spark: SparkSession, path: str) -> DataFrame:
    """Read orders CSV with explicit schema."""
    return spark.read \
        .schema(get_orders_schema()) \
        .option("header", "true") \
        .option("mode", "PERMISSIVE") \
        .csv(f"{path}/orders.csv")


def ingest_web_events(spark: SparkSession, path: str) -> DataFrame:
    """Read web events JSONL with explicit schema."""
    return spark.read \
        .schema(get_web_events_schema()) \
        .option("mode", "PERMISSIVE") \
        .json(f"{path}/web_events.jsonl")
