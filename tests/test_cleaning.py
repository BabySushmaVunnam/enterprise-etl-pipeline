"""Unit tests for cleaning module."""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from src import cleaning
from datetime import datetime


@pytest.fixture(scope="session")
def spark():
    """Create SparkSession for tests."""
    return SparkSession.builder \
        .appName("test") \
        .master("local") \
        .getOrCreate()


def test_clean_customers_deduplicates(spark):
    """Test that customer cleaning deduplicates by customer_id."""
    schema = StructType([
        StructField("customer_id", StringType()),
        StructField("name", StringType()),
        StructField("email", StringType()),
        StructField("country", StringType()),
        StructField("created_at", TimestampType()),
    ])

    data = [
        ("C001", "Alice", "alice@example.com", "usa", datetime(2024, 1, 1)),
        ("C001", "Alice Updated", "alice@example.com", "USA", datetime(2024, 1, 2)),  # Duplicate, newer
        ("C002", "Bob", None, "Canada", datetime(2024, 1, 1)),
    ]

    df = spark.createDataFrame(data, schema=schema)
    cleaned = cleaning.clean_customers(df)

    assert cleaned.count() == 2, "Should have 2 unique customers"
    assert cleaned.filter(cleaned.country == "USA").count() == 1


def test_clean_products_casts_price(spark):
    """Test that product cleaning casts prices to double."""
    schema = StructType([
        StructField("product_id", StringType()),
        StructField("name", StringType()),
        StructField("category", StringType()),
        StructField("brand", StringType()),
        StructField("unit_price", StringType()),
    ])

    data = [
        ("P001", "Laptop", "Electronics", "BrandA", "999.99"),
        ("P002", "Book", "Books", "BrandB", "invalid"),  # Invalid price
        ("P003", "Pen", "Stationery", None, "2.50"),
    ]

    df = spark.createDataFrame(data, schema=schema)
    cleaned = cleaning.clean_products(df)

    # Check that valid prices are cast
    prices = cleaned.select("unit_price").collect()
    assert all(isinstance(p[0], (float, type(None))) for p in prices)


def test_clean_orders_filters_negative_quantity(spark):
    """Test that order cleaning filters out negative quantities."""
    schema = StructType([
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("product_id", StringType()),
        StructField("quantity", StringType()),
        StructField("unit_price", StringType()),
        StructField("order_date", TimestampType()),
    ])

    data = [
        ("O001", "C001", "P001", "5", "100.0", datetime(2024, 1, 1)),
        ("O002", "C001", "P002", "-2", "50.0", datetime(2024, 1, 2)),  # Negative
        ("O003", "C002", "P003", "1", "25.0", datetime(2024, 1, 3)),
    ]

    df = spark.createDataFrame(data, schema=schema)
    cleaned = cleaning.clean_orders(df)

    assert cleaned.count() == 2, "Should filter out order with negative quantity"
