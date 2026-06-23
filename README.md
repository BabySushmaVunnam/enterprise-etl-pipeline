# Enterprise Analytics ETL Pipeline

A production-style, end-to-end ETL pipeline built with PySpark and orchestrated with Apache Airflow. It ingests messy, multi-format enterprise data, cleans and de-duplicates it, enforces data quality through a reusable check framework, and delivers curated star and snowflake dimensional models (plus an ML feature table) optimized for dashboards, KPI tracking, and downstream machine learning.

This repository is a reference implementation that runs end-to-end on a laptop against synthetic sample data. The same code scales to 50M+ records on a real Spark cluster simply by pointing it at larger inputs.

## Architecture

```
                 ┌────────────────── Apache Airflow DAG ──────────────────┐
                 │                                                         │
  raw feeds      │   ingest ─▶ schema_check ─▶ dq_gate ─▶ build_star ─▶ │
  (CSV + JSON)   │                                      └▶ build_snowflake │
      │          │                                                        ▼
      ▼          │                                         build_features ▶ notify
 ┌──────────┐    └────────────────────────────────────────────────────────┘
 │ data/raw │         │           │              │                │
 └──────────┘     ingestion ▶ cleaning ▶ data_quality ▶ transform ▶ modeling
                  (schemas)   (dedup,    (checks,        (broadcast  (star +
                              casting,   profiling)      joins,      snowflake,
                              canonical)                  windows,    ML features)
                                                          UDFs, aggs)
```

Every stage is an importable function in `src/`, so the local driver (`src/run_pipeline.py`) and the Airflow DAG (`dags/enterprise_etl_dag.py`) execute the same logic—the DAG just splits it into independently-retryable tasks with quality gates and notifications.

## Source Data Model

| Feed | Format | Notes |
|------|--------|-------|
| `customers.csv` | structured CSV | inconsistent country casing, some nulls, malformed emails |
| `products.csv` | structured CSV | unit_price stored as a string |
| `orders.csv` | structured CSV | ~2% duplicate order_ids, some negative quantities, future timestamps |
| `web_events.jsonl` | semi-structured JSON-lines | nested properties object (device, page, referrer) |

The messiness is intentional—it gives the cleaning and data-quality layers real work to do, exactly as a production landing zone would.

## Pipeline Stages

### Ingestion (`src/ingestion.py`)
Reads each multi-format feed with an explicit schema (no inference: faster, and a first guard against schema drift).

### Cleaning (`src/cleaning.py`)
- Trims/canonicalizes categoricals (so `usa`, `USA`, `United States` collapse to one value)
- Casts string numbers/timestamps
- Deduplicates via a window function (keeps the latest record per key)

### Data Quality (`src/data_quality/`)
Reusable framework of composable checks:
- `not_null` — ensure column is not null
- `unique` — ensure uniqueness constraints
- `referential_integrity` — FK validation
- `value_range` — numeric bounds checking
- `not_in_future` — timestamp validation
- `zscore_anomalies` — statistical outlier detection
- `profile()` — per-column statistics

Blocking failures raise and fail the Airflow task; anomalies are surfaced as warnings.

### Transformation (`src/transform.py`)
- Enriches orders with broadcast joins against small dimensions
- Computes line revenue
- Derives window-function features (running revenue, order sequence, recency, per-category product ranking)
- Builds daily KPI aggregates
- Engineers a customer feature table (ML-ready)

Includes both a plain UDF and a vectorized `pandas_udf`.

### Modeling (`src/modeling/`)
- **Star schema**: `fact_sales` at order-line grain → `dim_customer`, `dim_product`, `dim_date`
- **Snowflake variant**: `dim_product` normalized into `dim_brand` + `dim_category`
- Surrogate keys are deterministic `xxhash64` of the natural key
- Reference DDL in `src/modeling/schema_ddl.sql`

### Load
Writes curated tables to the warehouse as partitioned, snappy parquet (`fact` partitioned by `order_date` for partition pruning).

## Performance Optimizations

The pipeline targets ~45% runtime reduction over a naive implementation through:

- **Adaptive Query Execution** — runtime partition coalescing and skew-join handling
- **Broadcast joins** — dimensions broadcast so the large fact table is never shuffled for enrichment
- **Partitioning strategy** — output partitioned by date; shuffle-partition count tuned so small data doesn't fan out into hundreds of tiny tasks
- **Window functions** instead of self-joins — running totals and rankings in a single pass
- **Caching** of reused DataFrames (cleaned dimensions, enriched orders) so they aren't recomputed for each downstream branch

## Quickstart (Local)

### 1. Install dependencies
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

**Note:** A JDK 8/11/17 must be on `PATH` for Spark.

### 2. Generate messy sample data
```bash
python -m src.generate_sample_data --orders 200000 --out data/raw
```

This generates:
- 1,000 customers (with inconsistencies)
- 500 products (string prices, nulls)
- 200,000 orders (duplicates, negatives, future dates)
- 50,000 web events (JSON-lines)

No Spark needed; pure pandas/numpy.

### 3. Run the whole pipeline locally
```bash
python -m src.run_pipeline --raw data/raw --warehouse data/warehouse
```

Outputs land under `data/warehouse/` (star/, snowflake/, marts/).

### 4. Run tests
```bash
pytest -q
```

## Scaling to Production / 50M+ Records

Generate or point at larger inputs:
```bash
python -m src.generate_sample_data --orders 50000000 --out data/raw
```

Or point to your real feeds in S3/ADLS/GCS:
```bash
aws s3 sync s3://my-bucket/raw data/raw
```

Submit with `spark-submit`:
```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --executor-memory 16g \
  --driver-memory 4g \
  --executor-cores 8 \
  --conf spark.sql.shuffle.partitions=400 \
  src/run_pipeline.py \
  --raw s3://my-bucket/raw \
  --warehouse s3://my-bucket/warehouse
```

Increase `shuffle_partitions` and `broadcast_threshold_mb` in `config/pipeline_config.yaml` to match data volume and cluster.

## Deploying the Airflow DAG

1. Make `src/` importable by Airflow workers:
   ```bash
   pip install -e .
   ```

2. Copy `dags/enterprise_etl_dag.py` into your Airflow `dags/` folder.

3. Set Airflow Variables:
   ```
   etl_raw_dir: s3://my-bucket/raw
   etl_warehouse_dir: s3://my-bucket/warehouse
   ```

4. Replace the `_send()` notification stub with your Slack/email operator.

5. Trigger the DAG:
   ```bash
   airflow dags trigger enterprise_etl_pipeline
   ```

## Project Layout

```
enterprise-etl-pipeline/
├── config/
│   └── pipeline_config.yaml      # Paths, Spark tuning, DQ thresholds
├── dags/
│   └── enterprise_etl_dag.py     # Airflow orchestration
├── src/
│   ├── spark_session.py          # Tuned SparkSession factory
│   ├── generate_sample_data.py   # Synthetic messy data generator
│   ├── ingestion.py              # Multi-format readers
│   ├── cleaning.py               # Standardize, cast, dedup
│   ├── transform.py              # Broadcast joins, windows, UDFs
│   ├── run_pipeline.py           # Local end-to-end driver
│   ├── data_quality/
│   │   ├── checks.py             # Reusable DQ framework
│   │   └── profiling.py          # Per-column profiling
│   └── modeling/
│       ├── star_schema.py        # Star + snowflake builders
│       └── schema_ddl.sql        # Reference DDL
├── tests/
│   ├── test_cleaning.py          # Cleaning tests
│   └── test_data_quality.py      # DQ tests
├── data/
│   ├── raw/                      # (generated)
│   └── warehouse/                # (generated)
├── requirements.txt
├── README.md
└── .gitignore
```

## Tech Stack

- **PySpark** — distributed data processing
- **Apache Airflow** — workflow orchestration
- **Parquet** — columnar storage (snappy compression)
- **pandas/numpy** — synthetic data generation
- **pytest** — unit tests
- **Storage-agnostic** — local FS, S3, ADLS, GCS
- **Warehouse-portable** — models runnable on Spark SQL, Snowflake, Redshift, BigQuery

## Testing

Run unit tests:
```bash
pytest -v
```

Run with coverage:
```bash
pytest --cov=src tests/
```

## Contributing

This is a reference implementation. Feel free to extend it:
- Add more data quality checks
- Implement additional transformations
- Deploy to your favorite warehouse
- Customize notifications and error handling

## License

Open source; use freely in production or educational contexts.
