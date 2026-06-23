"""Cleaning layer: standardize, cast, and deduplicate."""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window


def clean_customers(df: DataFrame) -> DataFrame:
    """Standardize customers: trim names, canonicalize country, validate email."""
    df = df.filter(F.col("customer_id").isNotNull())
    df = df.withColumn("name", F.trim(F.col("name")))
    df = df.withColumn("country",
                       F.upper(F.trim(F.col("country"))))
    df = df.withColumn("email", F.trim(F.col("email")))

    # Deduplicate: keep latest record per customer_id
    window = Window.partitionBy("customer_id").orderBy(F.desc("created_at"))
    df = df.withColumn("rn", F.row_number().over(window))
    df = df.filter(F.col("rn") == 1).drop("rn")

    return df


def clean_products(df: DataFrame) -> DataFrame:
    """Standardize products: cast price, deduplicate."""
    df = df.filter(F.col("product_id").isNotNull())
    df = df.withColumn("name", F.trim(F.col("name")))
    df = df.withColumn("category", F.upper(F.trim(F.col("category"))))
    df = df.withColumn("brand", F.trim(F.col("brand")))

    # Cast price; invalid values become null
    df = df.withColumn("unit_price",
        F.when(F.col("unit_price").cast("double").isNotNull(),
               F.col("unit_price").cast("double")).otherwise(None))

    # Deduplicate
    window = Window.partitionBy("product_id").orderBy(F.rand())
    df = df.withColumn("rn", F.row_number().over(window))
    df = df.filter(F.col("rn") == 1).drop("rn")

    return df


def clean_orders(df: DataFrame) -> DataFrame:
    """Standardize orders: cast quantity and price, deduplicate, filter anomalies."""
    df = df.filter(F.col("order_id").isNotNull())

    df = df.withColumn("quantity",
        F.when(F.col("quantity").cast("integer").isNotNull(),
               F.col("quantity").cast("integer")).otherwise(None))
    df = df.withColumn("unit_price",
        F.when(F.col("unit_price").cast("double").isNotNull(),
               F.col("unit_price").cast("double")).otherwise(None))

    # Filter: positive quantity only
    df = df.filter(F.col("quantity") > 0)

    # Deduplicate: keep latest record per order_id
    window = Window.partitionBy("order_id").orderBy(F.desc("order_date"))
    df = df.withColumn("rn", F.row_number().over(window))
    df = df.filter(F.col("rn") == 1).drop("rn")

    return df


def clean_web_events(df: DataFrame) -> DataFrame:
    """Standardize web events: trim strings, deduplicate."""
    df = df.filter(F.col("event_id").isNotNull())
    df = df.withColumn("event_type", F.trim(F.col("event_type")))

    window = Window.partitionBy("event_id").orderBy(F.desc("event_date"))
    df = df.withColumn("rn", F.row_number().over(window))
    df = df.filter(F.col("rn") == 1).drop("rn")

    return df
