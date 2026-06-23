"""Data quality checks framework: composable, reusable validators."""
from pyspark.sql import DataFrame, functions as F
from typing import List, Dict, Tuple
import logging

logger = logging.getLogger(__name__)


class DQCheck:
    """Base class for data quality checks."""

    def __init__(self, name: str):
        self.name = name

    def run(self, df: DataFrame, context: str = "") -> Tuple[bool, str]:
        """Run check; return (passed, message)."""
        raise NotImplementedError


class NotNullCheck(DQCheck):
    """Ensure column is not null."""

    def __init__(self, column: str):
        super().__init__(f"not_null({column})")
        self.column = column

    def run(self, df: DataFrame, context: str = "") -> Tuple[bool, str]:
        null_count = df.filter(F.col(self.column).isNull()).count()
        total_count = df.count()
        null_fraction = null_count / total_count if total_count > 0 else 0
        passed = null_count == 0
        msg = f"{self.name}: {null_count} nulls ({null_fraction:.2%}) in {context}"
        return passed, msg


class UniqueCheck(DQCheck):
    """Ensure column(s) are unique."""

    def __init__(self, columns: List[str]):
        self.columns = columns
        super().__init__(f"unique({', '.join(columns)})")

    def run(self, df: DataFrame, context: str = "") -> Tuple[bool, str]:
        duplicates = df.groupBy(*self.columns).count() \
            .filter(F.col("count") > 1).count()
        passed = duplicates == 0
        msg = f"{self.name}: {duplicates} duplicate groups in {context}"
        return passed, msg


class ReferentialIntegrityCheck(DQCheck):
    """Ensure foreign key references exist in parent table."""

    def __init__(self, fk_columns: List[str], ref_df: DataFrame, ref_columns: List[str]):
        super().__init__(f"referential_integrity")
        self.fk_columns = fk_columns
        self.ref_df = ref_df
        self.ref_columns = ref_columns

    def run(self, df: DataFrame, context: str = "") -> Tuple[bool, str]:
        ref_keys = self.ref_df.select(*self.ref_columns).distinct()
        orphaned = df.join(ref_keys,
                          [df[fk] == ref_keys[ref] for fk, ref in zip(self.fk_columns, self.ref_columns)],
                          "left_anti")
        orphan_count = orphaned.count()
        passed = orphan_count == 0
        msg = f"{self.name}: {orphan_count} orphaned records in {context}"
        return passed, msg


class ValueRangeCheck(DQCheck):
    """Ensure column values are within [min, max]."""

    def __init__(self, column: str, min_val: float, max_val: float):
        super().__init__(f"value_range({column})")
        self.column = column
        self.min_val = min_val
        self.max_val = max_val

    def run(self, df: DataFrame, context: str = "") -> Tuple[bool, str]:
        out_of_range = df.filter(
            (F.col(self.column) < self.min_val) |
            (F.col(self.column) > self.max_val)
        ).count()
        passed = out_of_range == 0
        msg = f"{self.name}: {out_of_range} values outside [{self.min_val}, {self.max_val}] in {context}"
        return passed, msg


class NotInFutureCheck(DQCheck):
    """Ensure timestamp column is not in the future."""

    def __init__(self, column: str):
        super().__init__(f"not_in_future({column})")
        self.column = column

    def run(self, df: DataFrame, context: str = "") -> Tuple[bool, str]:
        now = F.current_timestamp()
        in_future = df.filter(F.col(self.column) > now).count()
        passed = in_future == 0
        msg = f"{self.name}: {in_future} records in future in {context}"
        return passed, msg


class ZScoreAnomalyCheck(DQCheck):
    """Flag statistical outliers (z-score > threshold)."""

    def __init__(self, column: str, threshold: float = 3.0):
        super().__init__(f"zscore_anomaly({column})")
        self.column = column
        self.threshold = threshold

    def run(self, df: DataFrame, context: str = "") -> Tuple[bool, str]:
        stats = df.agg(
            F.mean(self.column).alias("mean"),
            F.stddev(self.column).alias("stddev")
        ).collect()[0]

        mean = stats["mean"]
        stddev = stats["stddev"]

        if stddev == 0 or stddev is None:
            return True, f"{self.name}: constant column in {context}"

        anomalies = df.filter(
            F.abs((F.col(self.column) - mean) / stddev) > self.threshold
        ).count()

        msg = f"{self.name}: {anomalies} anomalies (z > {self.threshold}) in {context}"
        return True, msg  # Anomalies are warnings, not failures


def run_quality_checks(df: DataFrame, checks: List[DQCheck], fail_on_any: bool = True) -> bool:
    """Run all checks and return overall pass/fail."""
    all_passed = True
    for check in checks:
        passed, msg = check.run(df, context=df.name if hasattr(df, 'name') else 'data')
        level = "PASS" if passed else "FAIL"
        logger.info(f"[{level}] {msg}")

        if not passed and fail_on_any:
            all_passed = False

    return all_passed
