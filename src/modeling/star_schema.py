"""Star and snowflake schema builders."""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import LongType


def xxhash64(column_list):
    """Deterministic hash for surrogate key generation."""
    return F.hash(*column_list).cast(LongType()).alias("surrogate_key")


def build_dim_customer(customers: DataFrame) -> DataFrame:
    """Build customer dimension."""
    dim = customers.select(
        xxhash64([F.col("customer_id")]),
        "customer_id",
        "name",
        "email",
        "country",
        "created_at",
    ).withColumnRenamed("surrogate_key", "customer_key")
    return dim.distinct()


def build_dim_product(products: DataFrame) -> DataFrame:
    """Build product dimension."""
    dim = products.select(
        xxhash64([F.col("product_id")]),
        "product_id",
        "name",
        "category",
        "brand",
        "unit_price",
    ).withColumnRenamed("surrogate_key", "product_key")
    return dim.distinct()


def build_dim_date(orders: DataFrame) -> DataFrame:
    """Build date dimension from order dates."""
    dates = orders.select(
        F.col("order_date").cast("date").alias("date")
    ).distinct()

    dates = dates.withColumn(
        F.date_format("date", "yyyy-MM-dd").alias("date_str")
    ).withColumn(
        F.year("date").alias("year")
    ).withColumn(
        F.month("date").alias("month")
    ).withColumn(
        F.dayofmonth("date").alias("day")
    ).withColumn(
        F.weekofyear("date").alias("week")
    ).withColumn(
        F.quarter("date").alias("quarter")
    )

    dates = dates.select(
        xxhash64([F.col("date_str")]),
        "date",
        "year",
        "month",
        "day",
        "week",
        "quarter",
    ).withColumnRenamed("surrogate_key", "date_key")

    return dates.distinct()


def build_dim_brand(products: DataFrame) -> DataFrame:
    """Build brand dimension (snowflake)."""
    dim = products.select("brand").distinct()
    dim = dim.withColumn(
        xxhash64([F.col("brand")]),
    ).withColumnRenamed("surrogate_key", "brand_key")
    return dim


def build_dim_category(products: DataFrame) -> DataFrame:
    """Build category dimension (snowflake)."""
    dim = products.select("category").distinct()
    dim = dim.withColumn(
        xxhash64([F.col("category")]),
    ).withColumnRenamed("surrogate_key", "category_key")
    return dim


def build_fact_sales_star(orders: DataFrame, dim_customer: DataFrame,
                          dim_product: DataFrame, dim_date: DataFrame) -> DataFrame:
    """Build star schema fact table."""
    fact = orders.join(
        dim_customer.select("customer_key", "customer_id"),
        "customer_id",
        "left"
    ).join(
        dim_product.select("product_key", "product_id"),
        "product_id",
        "left"
    ).join(
        dim_date.select("date_key", "date"),
        F.col("order_date").cast("date") == F.col("date"),
        "left"
    )

    fact = fact.select(
        xxhash64([F.col("order_id")]),
        "customer_key",
        "product_key",
        "date_key",
        "order_id",
        "quantity",
        "line_revenue",
        "order_date",
    ).withColumnRenamed("surrogate_key", "sales_key")

    return fact


def build_fact_sales_snowflake(orders: DataFrame, dim_customer: DataFrame,
                               dim_product: DataFrame, dim_date: DataFrame,
                               dim_brand: DataFrame, dim_category: DataFrame) -> DataFrame:
    """Build snowflake schema fact table."""
    # Join product with brand and category
    product_enriched = dim_product.join(
        dim_brand,
        "brand",
        "left"
    ).join(
        dim_category,
        "category",
        "left"
    )

    fact = orders.join(
        dim_customer.select("customer_key", "customer_id"),
        "customer_id",
        "left"
    ).join(
        product_enriched.select("product_key", "product_id", "brand_key", "category_key"),
        "product_id",
        "left"
    ).join(
        dim_date.select("date_key", "date"),
        F.col("order_date").cast("date") == F.col("date"),
        "left"
    )

    fact = fact.select(
        xxhash64([F.col("order_id")]),
        "customer_key",
        "product_key",
        "brand_key",
        "category_key",
        "date_key",
        "quantity",
        "line_revenue",
        "order_date",
    ).withColumnRenamed("surrogate_key", "sales_key")

    return fact
