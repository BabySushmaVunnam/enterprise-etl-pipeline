"""Unit tests for data quality checks."""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from src.data_quality import checks
from datetime import datetime


@pytest.fixture(scope="session")
def spark():
    """Create SparkSession for tests."""
    return SparkSession.builder \
        .appName("test-dq") \
        .master("local") \
        .getOrCreate()


def test_not_null_check_passes(spark):
    """Test that not_null check passes when all values are non-null."""
    schema = StructType([
        StructField("id", StringType()),
        StructField("name", StringType()),
    ])
    data = [("1", "Alice"), ("2", "Bob")]
    df = spark.createDataFrame(data, schema=schema)

    check = checks.NotNullCheck("id")
    passed, msg = check.run(df, context="test")

    assert passed, "Should pass when no nulls"


def test_not_null_check_fails(spark):
    """Test that not_null check fails when nulls are present."""
    schema = StructType([
        StructField("id", StringType()),
        StructField("name", StringType()),
    ])
    data = [("1", "Alice"), (None, "Bob")]
    df = spark.createDataFrame(data, schema=schema)

    check = checks.NotNullCheck("id")
    passed, msg = check.run(df, context="test")

    assert not passed, "Should fail when nulls present"


def test_unique_check_passes(spark):
    """Test that unique check passes with unique values."""
    schema = StructType([
        StructField("id", StringType()),
        StructField("name", StringType()),
    ])
    data = [("1", "Alice"), ("2", "Bob"), ("3", "Charlie")]
    df = spark.createDataFrame(data, schema=schema)

    check = checks.UniqueCheck(["id"])
    passed, msg = check.run(df, context="test")

    assert passed, "Should pass with unique values"


def test_unique_check_fails_with_duplicates(spark):
    """Test that unique check fails with duplicates."""
    schema = StructType([
        StructField("id", StringType()),
        StructField("name", StringType()),
    ])
    data = [("1", "Alice"), ("1", "Alice2"), ("2", "Bob")]
    df = spark.createDataFrame(data, schema=schema)

    check = checks.UniqueCheck(["id"])
    passed, msg = check.run(df, context="test")

    assert not passed, "Should fail with duplicates"


def test_value_range_check_passes(spark):
    """Test that value range check passes for valid ranges."""
    schema = StructType([
        StructField("id", StringType()),
        StructField("quantity", IntegerType()),
    ])
    data = [("1", 5), ("2", 10), ("3", 20)]
    df = spark.createDataFrame(data, schema=schema)

    check = checks.ValueRangeCheck("quantity", min_val=1, max_val=100)
    passed, msg = check.run(df, context="test")

    assert passed, "Should pass when values in range"


def test_value_range_check_fails(spark):
    """Test that value range check fails for out-of-range values."""
    schema = StructType([
        StructField("id", StringType()),
        StructField("quantity", IntegerType()),
    ])
    data = [("1", 5), ("2", 150), ("3", 20)]
    df = spark.createDataFrame(data, schema=schema)

    check = checks.ValueRangeCheck("quantity", min_val=1, max_val=100)
    passed, msg = check.run(df, context="test")

    assert not passed, "Should fail when values out of range"


def test_not_in_future_check_passes(spark):
    """Test that future date check passes for past/present dates."""
    schema = StructType([
        StructField("id", StringType()),
        StructField("event_date", TimestampType()),
    ])
    data = [
        ("1", datetime(2024, 1, 1)),
        ("2", datetime(2024, 6, 1)),
    ]
    df = spark.createDataFrame(data, schema=schema)

    check = checks.NotInFutureCheck("event_date")
    passed, msg = check.run(df, context="test")

    assert passed, "Should pass for past dates"
