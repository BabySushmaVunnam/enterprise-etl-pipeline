-- Star Schema DDL

-- Dimension: Customer
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key BIGINT PRIMARY KEY,
    customer_id STRING NOT NULL,
    name STRING,
    email STRING,
    country STRING,
    created_at TIMESTAMP
);

-- Dimension: Product
CREATE TABLE IF NOT EXISTS dim_product (
    product_key BIGINT PRIMARY KEY,
    product_id STRING NOT NULL,
    name STRING,
    category STRING,
    brand STRING,
    unit_price DOUBLE
);

-- Dimension: Date
CREATE TABLE IF NOT EXISTS dim_date (
    date_key BIGINT PRIMARY KEY,
    date DATE NOT NULL,
    year INT,
    month INT,
    day INT,
    week INT,
    quarter INT
);

-- Fact: Sales (Star)
CREATE TABLE IF NOT EXISTS fact_sales (
    sales_key BIGINT PRIMARY KEY,
    customer_key BIGINT NOT NULL,
    product_key BIGINT NOT NULL,
    date_key BIGINT NOT NULL,
    order_id STRING NOT NULL,
    quantity INT,
    line_revenue DOUBLE,
    order_date TIMESTAMP
) PARTITIONED BY (order_date);

-- Snowflake Schema: Additional Dimensions

-- Dimension: Brand
CREATE TABLE IF NOT EXISTS dim_brand (
    brand_key BIGINT PRIMARY KEY,
    brand STRING NOT NULL
);

-- Dimension: Category
CREATE TABLE IF NOT EXISTS dim_category (
    category_key BIGINT PRIMARY KEY,
    category STRING NOT NULL
);

-- Fact: Sales (Snowflake)
CREATE TABLE IF NOT EXISTS fact_sales_snowflake (
    sales_key BIGINT PRIMARY KEY,
    customer_key BIGINT NOT NULL,
    product_key BIGINT NOT NULL,
    brand_key BIGINT,
    category_key BIGINT,
    date_key BIGINT NOT NULL,
    quantity INT,
    line_revenue DOUBLE,
    order_date TIMESTAMP
) PARTITIONED BY (order_date);

-- Marts

-- Customer Feature Table (ML Ready)
CREATE TABLE IF NOT EXISTS mart_customer_features (
    customer_id STRING PRIMARY KEY,
    lifetime_orders INT,
    lifetime_value DOUBLE,
    avg_order_value DOUBLE,
    last_purchase_date TIMESTAMP,
    first_purchase_date TIMESTAMP,
    days_since_purchase INT,
    country STRING
);

-- Daily KPIs
CREATE TABLE IF NOT EXISTS mart_daily_kpis (
    order_date DATE PRIMARY KEY,
    daily_revenue DOUBLE,
    order_count INT,
    customer_count INT,
    aov DOUBLE
);
