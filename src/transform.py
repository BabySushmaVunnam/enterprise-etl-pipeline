"""Transformation layer: enrichment, aggregation, and feature engineering."""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType
from datetime import datetime


def compute_line_revenue(orders: DataFrame) -> DataFrame:
    """Compute line_revenue = quantity * unit_price."""
    orders = orders.withColumn("line_revenue",
                              F.col("quantity") * F.col("unit_price"))
    return orders


def enrich_orders(orders: DataFrame, customers: DataFrame, products: DataFrame) -> DataFrame:
    """Broadcast-join orders with dimensions."""
    # Broadcast small dimensions
    orders = orders.join(
        F.broadcast(customers.select("customer_id", "name", "country")),
        "customer_id",
        "left"
    )
    orders = orders.join(
        F.broadcast(products.select("product_id", "name", "category", "brand", "unit_price")),
        "product_id",
        "left"
    )
    return orders


@F.pandas_udf(DoubleType())
def pandas_revenue_udf(quantities, prices):
    """Vectorized pandas UDF for computing revenue."""
    return quantities * prices


def compute_window_features(orders: DataFrame) -> DataFrame:
    """Compute running totals, rankings, and recency features."""
    # Window partitioned by customer_id, ordered by order_date
    customer_window = Window.partitionBy("customer_id").orderBy("order_date")

    orders = orders.withColumn(
        "running_total_revenue",
        F.sum("line_revenue").over(customer_window)
    )

    orders = orders.withColumn(
        "order_sequence",
        F.row_number().over(customer_window)
    )

    orders = orders.withColumn(
        "recency_days",
        F.datediff(F.max("order_date").over(Window.partitionBy("customer_id")), "order_date")
    )

    # Per-category product ranking
    category_window = Window.partitionBy("category").orderBy(F.desc("line_revenue"))
    orders = orders.withColumn(
        "product_rank_in_category",
        F.row_number().over(category_window)
    )

    return orders


def compute_daily_kpis(orders: DataFrame) -> DataFrame:
    """Aggregate daily KPIs: revenue, orders, customers, AOV."""
    daily_kpis = orders.groupBy(
        F.col("order_date").cast("date").alias("order_date")
    ).agg(
        F.sum("line_revenue").alias("daily_revenue"),
        F.countDistinct("order_id").alias("order_count"),
        F.countDistinct("customer_id").alias("customer_count"),
        (F.sum("line_revenue") / F.countDistinct("order_id")).alias("aov"),
    )
    return daily_kpis.orderBy("order_date")


def build_customer_features(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Build customer feature table for ML."""
    customer_features = orders.groupBy("customer_id").agg(
        F.count("order_id").alias("lifetime_orders"),
        F.sum("line_revenue").alias("lifetime_value"),
        F.avg("line_revenue").alias("avg_order_value"),
        F.max("order_date").alias("last_purchase_date"),
        F.min("order_date").alias("first_purchase_date"),
    )

    customer_features = customer_features.withColumn(
        "days_since_purchase",
        F.datediff(F.current_date(), F.col("last_purchase_date"))
    )

    customer_features = customer_features.join(
        customers.select("customer_id", "country"),
        "customer_id",
        "left"
    )

    return customer_features
