"""Data profiling: compute per-column statistics."""
from pyspark.sql import DataFrame, functions as F
from typing import Dict, Any


def profile_dataframe(df: DataFrame, sample_fraction: float = 0.1) -> Dict[str, Any]:
    """Compute profiling statistics for a DataFrame."""
    sample_df = df.sample(fraction=min(sample_fraction, 1.0), seed=42)

    profile = {
        "row_count": df.count(),
        "columns": {}
    }

    for col in df.columns:
        col_data = df.select(col)
        col_profile = {
            "type": df.schema[col].dataType.typeName(),
            "null_count": col_data.filter(F.col(col).isNull()).count(),
            "unique_count": col_data.distinct().count(),
        }

        # Numeric statistics
        if df.schema[col].dataType.typeName() in ["integer", "long", "double", "float"]:
            stats = col_data.agg(
                F.min(col).alias("min"),
                F.max(col).alias("max"),
                F.avg(col).alias("mean"),
                F.stddev(col).alias("stddev"),
            ).collect()[0]
            col_profile.update({
                "min": stats["min"],
                "max": stats["max"],
                "mean": stats["mean"],
                "stddev": stats["stddev"],
            })

        profile["columns"][col] = col_profile

    return profile


def print_profile(profile: Dict[str, Any]):
    """Pretty-print profile statistics."""
    print(f"\n=== Profile: {profile['row_count']} rows ===")
    for col, col_profile in profile['columns'].items():
        print(f"\n{col}:")
        print(f"  Type: {col_profile['type']}")
        print(f"  Nulls: {col_profile['null_count']}")
        print(f"  Unique: {col_profile['unique_count']}")
        if "mean" in col_profile:
            print(f"  Range: [{col_profile['min']}, {col_profile['max']}]")
            print(f"  Mean: {col_profile['mean']:.2f}, Stddev: {col_profile['stddev']:.2f}")
