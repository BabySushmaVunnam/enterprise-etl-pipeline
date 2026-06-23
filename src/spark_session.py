"""Tuned SparkSession factory with Adaptive Query Execution and broadcast settings."""
from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "enterprise-etl-pipeline", config: dict = None):
    """Create and return a tuned SparkSession with AQE and optimization settings."""
    builder = SparkSession.builder.appName(app_name)

    default_config = {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.localShuffleReader.enabled": "true",
        "spark.sql.shuffle.partitions": "200",
        "spark.sql.broadcastTimeout": "3600",
        "spark.sql.autoBroadcastJoinThreshold": "100m",
        "spark.sql.files.ignoreCorruptFiles": "true",
        "spark.sql.files.ignoreMissingFiles": "true",
    }

    if config:
        default_config.update(config)

    for key, val in default_config.items():
        builder = builder.config(key, val)

    return builder.getOrCreate()
