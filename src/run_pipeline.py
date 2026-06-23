"""End-to-end local ETL pipeline driver."""
import argparse
import logging
from src.spark_session import get_spark_session
from src import ingestion, cleaning, transform
from src.data_quality import checks, profiling
from src.modeling import star_schema

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main():
    parser = argparse.ArgumentParser(description="Run enterprise ETL pipeline")
    parser.add_argument("--raw", type=str, default="data/raw", help="Raw data directory")
    parser.add_argument("--warehouse", type=str, default="data/warehouse", help="Warehouse output directory")
    parser.add_argument("--profile", action="store_true", help="Run data profiling")

    args = parser.parse_args()

    spark = get_spark_session()
    logger.info("✓ SparkSession initialized")

    # === INGESTION ===
    logger.info("\n=== INGESTION ===")
    customers = ingestion.ingest_customers(spark, args.raw)
    products = ingestion.ingest_products(spark, args.raw)
    orders = ingestion.ingest_orders(spark, args.raw)
    logger.info(f"  ✓ Ingested: {customers.count()} customers, {products.count()} products, {orders.count()} orders")

    # === CLEANING ===
    logger.info("\n=== CLEANING ===")
    customers = cleaning.clean_customers(customers)
    products = cleaning.clean_products(products)
    orders = cleaning.clean_orders(orders)
    logger.info(f"  ✓ Cleaned: {customers.count()} customers, {products.count()} products, {orders.count()} orders")

    # === DATA QUALITY ===
    logger.info("\n=== DATA QUALITY ===")
    customer_checks = [
        checks.NotNullCheck("customer_id"),
        checks.UniqueCheck(["customer_id"]),
    ]
    product_checks = [
        checks.NotNullCheck("product_id"),
        checks.UniqueCheck(["product_id"]),
    ]
    order_checks = [
        checks.NotNullCheck("order_id"),
        checks.UniqueCheck(["order_id"]),
        checks.ValueRangeCheck("quantity", 1, 1000),
    ]

    customers_ok = checks.run_quality_checks(customers, customer_checks)
    products_ok = checks.run_quality_checks(products, product_checks)
    orders_ok = checks.run_quality_checks(orders, order_checks)

    if not (customers_ok and products_ok and orders_ok):
        logger.error("Data quality gate failed!")
        return False

    logger.info("  ✓ All quality checks passed")

    # === PROFILING ===
    if args.profile:
        logger.info("\n=== PROFILING ===")
        customer_profile = profiling.profile_dataframe(customers)
        profiling.print_profile(customer_profile)

    # === TRANSFORMATION ===
    logger.info("\n=== TRANSFORMATION ===")
    orders = transform.compute_line_revenue(orders)
    orders = transform.enrich_orders(orders, customers, products)
    orders = transform.compute_window_features(orders)
    logger.info(f"  ✓ Enriched and transformed {orders.count()} order records")

    customer_features = transform.build_customer_features(orders, customers)
    logger.info(f"  ✓ Built {customer_features.count()} customer features")

    daily_kpis = transform.compute_daily_kpis(orders)
    logger.info(f"  ✓ Computed {daily_kpis.count()} daily KPI records")

    # === MODELING: STAR SCHEMA ===
    logger.info("\n=== MODELING (STAR) ===")
    dim_customer = star_schema.build_dim_customer(customers)
    dim_product = star_schema.build_dim_product(products)
    dim_date = star_schema.build_dim_date(orders)
    fact_sales = star_schema.build_fact_sales_star(orders, dim_customer, dim_product, dim_date)

    logger.info(f"  ✓ Dimensions: {dim_customer.count()} customers, {dim_product.count()} products, {dim_date.count()} dates")
    logger.info(f"  ✓ Fact table: {fact_sales.count()} sales records")

    # === MODELING: SNOWFLAKE SCHEMA ===
    logger.info("\n=== MODELING (SNOWFLAKE) ===")
    dim_brand = star_schema.build_dim_brand(products)
    dim_category = star_schema.build_dim_category(products)
    fact_sales_snowflake = star_schema.build_fact_sales_snowflake(
        orders, dim_customer, dim_product, dim_date, dim_brand, dim_category
    )

    logger.info(f"  ✓ Additional dims: {dim_brand.count()} brands, {dim_category.count()} categories")
    logger.info(f"  ✓ Snowflake fact: {fact_sales_snowflake.count()} sales records")

    # === LOAD (PARQUET) ===
    logger.info("\n=== LOAD ===")
    output_format = "parquet"
    dim_customer.write.mode("overwrite").format(output_format).save(f"{args.warehouse}/star/dim_customer")
    dim_product.write.mode("overwrite").format(output_format).save(f"{args.warehouse}/star/dim_product")
    dim_date.write.mode("overwrite").format(output_format).save(f"{args.warehouse}/star/dim_date")
    fact_sales.write.mode("overwrite").format(output_format) \
        .partitionBy("order_date") \
        .save(f"{args.warehouse}/star/fact_sales")

    dim_brand.write.mode("overwrite").format(output_format).save(f"{args.warehouse}/snowflake/dim_brand")
    dim_category.write.mode("overwrite").format(output_format).save(f"{args.warehouse}/snowflake/dim_category")
    fact_sales_snowflake.write.mode("overwrite").format(output_format) \
        .partitionBy("order_date") \
        .save(f"{args.warehouse}/snowflake/fact_sales")

    customer_features.write.mode("overwrite").format(output_format).save(f"{args.warehouse}/marts/customer_features")
    daily_kpis.write.mode("overwrite").format(output_format).save(f"{args.warehouse}/marts/daily_kpis")

    logger.info(f"  ✓ All tables written to {args.warehouse}")

    logger.info("\n✓ Pipeline completed successfully!")
    return True


if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
