"""
checks/health_checks.py
-----------------------
All health check logic. Each check is a class with a .run() method
that returns a CheckResult. Clean separation — easy to add new checks.

Design pattern used: Strategy pattern
  Each check implements the same interface (HealthCheck base class).
  The monitor simply iterates checks and calls .run() on each.
  Adding a new check = add a new class, zero changes to monitor core.
"""

from dataclasses import dataclass, field
from typing import List, Optional
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, count, isnan, isnull, when
import os


# ── Result model ──────────────────────────────────────────────────────────────

@dataclass
class CheckResult:
    check_name:   str
    status:       str          # PASS | WARN | FAIL
    metric_value: float
    threshold:    float
    message:      str
    recommendation: str = ""
    details:      dict  = field(default_factory=dict)

    @property
    def emoji(self):
        return {"PASS": "✅", "WARN": "⚠️ ", "FAIL": "❌"}.get(self.status, "❓")


@dataclass
class TableHealthReport:
    table_name:   str
    table_path:   str
    checked_at:   str
    results:      List[CheckResult]
    overall:      str = "PASS"   # PASS | WARN | FAIL

    def compute_overall(self):
        statuses = [r.status for r in self.results]
        if "FAIL" in statuses:
            self.overall = "FAIL"
        elif "WARN" in statuses:
            self.overall = "WARN"
        else:
            self.overall = "PASS"
        return self

    @property
    def pass_count(self):  return sum(1 for r in self.results if r.status == "PASS")
    @property
    def warn_count(self):  return sum(1 for r in self.results if r.status == "WARN")
    @property
    def fail_count(self):  return sum(1 for r in self.results if r.status == "FAIL")


# ── Base class ────────────────────────────────────────────────────────────────

class HealthCheck:
    """Base class for all health checks. Subclass and implement .run()"""
    name = "BaseCheck"

    def run(self, spark: SparkSession, table_path: str,
            df: DataFrame) -> CheckResult:
        raise NotImplementedError


# ── Check 1: Small files ──────────────────────────────────────────────────────

class SmallFilesCheck(HealthCheck):
    """
    Counts parquet files in the table directory.
    Many small files = slow metadata operations, bad read performance.
    Production context: Streaming writes create lots of small files.
    Fix: Iceberg rewriteDataFiles / Delta OPTIMIZE command.
    """
    name = "Small Files Check"

    def __init__(self, warn_threshold=50, fail_threshold=100):
        self.warn_threshold = warn_threshold
        self.fail_threshold = fail_threshold

    def run(self, spark: SparkSession, table_path: str,
            df: DataFrame) -> CheckResult:
        # Count parquet files recursively
        file_count = sum(
            1 for root, _, files in os.walk(table_path)
            for f in files if f.endswith(".parquet")
        )

        # Total size in MB
        total_bytes = sum(
            os.path.getsize(os.path.join(root, f))
            for root, _, files in os.walk(table_path)
            for f in files if f.endswith(".parquet")
        )
        avg_size_mb = (total_bytes / file_count / 1024 / 1024) if file_count > 0 else 0

        if file_count >= self.fail_threshold:
            status = "FAIL"
            recommendation = (
                f"Run OPTIMIZE on this table immediately. "
                f"{file_count} files averaging {avg_size_mb:.2f} MB each. "
                f"Target: fewer files of 128-256 MB each."
            )
        elif file_count >= self.warn_threshold:
            status = "WARN"
            recommendation = (
                f"Schedule compaction soon. {file_count} files detected. "
                f"Consider running OPTIMIZE during off-peak hours."
            )
        else:
            status = "PASS"
            recommendation = ""

        return CheckResult(
            check_name    = self.name,
            status        = status,
            metric_value  = file_count,
            threshold     = self.fail_threshold,
            message       = f"{file_count} parquet files found (avg {avg_size_mb:.2f} MB each)",
            recommendation= recommendation,
            details       = {"file_count": file_count,
                             "total_size_mb": round(total_bytes / 1024 / 1024, 2),
                             "avg_file_size_mb": round(avg_size_mb, 2)}
        )


# ── Check 2: Null rate ────────────────────────────────────────────────────────

class NullRateCheck(HealthCheck):
    """
    Checks null percentage for every column.
    High nulls in critical columns = data quality issue upstream.
    """
    name = "Null Rate Check"

    def __init__(self, warn_threshold=0.10, fail_threshold=0.30):
        self.warn_threshold = warn_threshold   # 10%
        self.fail_threshold = fail_threshold   # 30%

    def run(self, spark: SparkSession, table_path: str,
            df: DataFrame) -> CheckResult:
        total_rows = df.count()
        if total_rows == 0:
            return CheckResult(
                check_name="Null Rate Check", status="WARN",
                metric_value=0, threshold=self.fail_threshold,
                message="Table is empty", recommendation="Verify pipeline is running"
            )

        null_rates = {}
        worst_col  = None
        worst_rate = 0.0

        for c in df.columns:
            null_count = df.filter(
                isnull(col(c)) | (col(c).cast("string") == "null")
            ).count()
            rate = null_count / total_rows
            null_rates[c] = round(rate, 4)
            if rate > worst_rate:
                worst_rate = rate
                worst_col  = c

        # Status driven by worst column
        if worst_rate >= self.fail_threshold:
            status = "FAIL"
            recommendation = (
                f"Column '{worst_col}' has {worst_rate*100:.1f}% nulls — "
                f"exceeds {self.fail_threshold*100:.0f}% threshold. "
                f"Investigate upstream producer or apply NOT NULL constraint."
            )
        elif worst_rate >= self.warn_threshold:
            status = "WARN"
            recommendation = (
                f"Column '{worst_col}' has {worst_rate*100:.1f}% nulls. "
                f"Monitor trend — could indicate upstream data quality degradation."
            )
        else:
            status = "PASS"
            recommendation = ""

        # Only report columns with nulls
        cols_with_nulls = {k: f"{v*100:.1f}%" for k, v in null_rates.items() if v > 0}

        return CheckResult(
            check_name    = self.name,
            status        = status,
            metric_value  = round(worst_rate, 4),
            threshold     = self.fail_threshold,
            message       = (f"Worst null rate: {worst_rate*100:.1f}% in column '{worst_col}'"
                             if worst_col else "No nulls found"),
            recommendation= recommendation,
            details       = {"null_rates": cols_with_nulls,
                             "total_rows": total_rows}
        )


# ── Check 3: Freshness ────────────────────────────────────────────────────────

class FreshnessCheck(HealthCheck):
    """
    Checks how recently the table was last modified.
    Stale tables = broken upstream pipeline or missed SLA.
    Uses filesystem mtime as proxy for last write time.
    """
    name = "Freshness Check"

    def __init__(self, warn_hours=24, fail_hours=48):
        self.warn_hours = warn_hours
        self.fail_hours = fail_hours

    def run(self, spark: SparkSession, table_path: str,
            df: DataFrame) -> CheckResult:
        # Find most recent parquet file modification time
        latest_mtime = 0
        for root, _, files in os.walk(table_path):
            for f in files:
                if f.endswith(".parquet"):
                    mtime = os.path.getmtime(os.path.join(root, f))
                    if mtime > latest_mtime:
                        latest_mtime = mtime

        if latest_mtime == 0:
            return CheckResult(
                check_name="Freshness Check", status="FAIL",
                metric_value=999, threshold=self.fail_hours,
                message="No parquet files found",
                recommendation="Table may be corrupted or empty"
            )

        last_modified = datetime.fromtimestamp(latest_mtime)
        hours_since   = (datetime.now() - last_modified).total_seconds() / 3600

        if hours_since >= self.fail_hours:
            status = "FAIL"
            recommendation = (
                f"Table not updated in {hours_since:.1f} hours "
                f"(threshold: {self.fail_hours}h). "
                f"Check upstream Spark job / Airflow DAG for failures."
            )
        elif hours_since >= self.warn_hours:
            status = "WARN"
            recommendation = (
                f"Table is {hours_since:.1f} hours old. "
                f"Verify pipeline schedule matches SLA requirements."
            )
        else:
            status = "PASS"
            recommendation = ""

        return CheckResult(
            check_name    = self.name,
            status        = status,
            metric_value  = round(hours_since, 2),
            threshold     = self.fail_hours,
            message       = (f"Last updated {hours_since:.1f} hours ago "
                             f"({last_modified.strftime('%Y-%m-%d %H:%M:%S')})"),
            recommendation= recommendation,
            details       = {"last_modified": last_modified.isoformat(),
                             "hours_since_update": round(hours_since, 2)}
        )


# ── Check 4: Row count anomaly ────────────────────────────────────────────────

class RowCountCheck(HealthCheck):
    """
    Validates row count is above minimum expected threshold.
    Sudden drop in rows = upstream issue (empty Kafka topic, failed job).
    """
    name = "Row Count Check"

    def __init__(self, min_rows=1000):
        self.min_rows = min_rows

    def run(self, spark: SparkSession, table_path: str,
            df: DataFrame) -> CheckResult:
        row_count = df.count()

        if row_count == 0:
            status = "FAIL"
            recommendation = "Table is completely empty. Pipeline may have failed entirely."
        elif row_count < self.min_rows:
            status = "WARN"
            recommendation = (
                f"Row count {row_count:,} is below minimum threshold {self.min_rows:,}. "
                f"Could indicate partial pipeline failure or low data volume."
            )
        else:
            status = "PASS"
            recommendation = ""

        return CheckResult(
            check_name    = self.name,
            status        = status,
            metric_value  = row_count,
            threshold     = self.min_rows,
            message       = f"{row_count:,} rows found (min: {self.min_rows:,})",
            recommendation= recommendation,
            details       = {"row_count": row_count}
        )


# ── Check 5: Partition skew ───────────────────────────────────────────────────

class PartitionSkewCheck(HealthCheck):
    """
    Checks if one partition holds a disproportionate share of data.
    Skewed partitions = one executor does 90% of work = slow jobs.
    Detects skew by comparing largest partition to average.
    """
    name = "Partition Skew Check"

    def __init__(self, skew_ratio_warn=3.0, skew_ratio_fail=10.0):
        self.skew_ratio_warn = skew_ratio_warn
        self.skew_ratio_fail = skew_ratio_fail

    def run(self, spark: SparkSession, table_path: str,
            df: DataFrame) -> CheckResult:
        # Count files per partition directory
        partition_sizes = {}
        for entry in os.scandir(table_path):
            if entry.is_dir() and not entry.name.startswith("_"):
                size = sum(
                    os.path.getsize(os.path.join(r, f))
                    for r, _, files in os.walk(entry.path)
                    for f in files if f.endswith(".parquet")
                )
                if size > 0:
                    partition_sizes[entry.name] = size

        if len(partition_sizes) < 2:
            return CheckResult(
                check_name="Partition Skew Check", status="PASS",
                metric_value=1.0, threshold=self.skew_ratio_fail,
                message="Table is not partitioned or has single partition",
                recommendation=""
            )

        avg_size    = sum(partition_sizes.values()) / len(partition_sizes)
        max_part    = max(partition_sizes, key=partition_sizes.get)
        max_size    = partition_sizes[max_part]
        skew_ratio  = max_size / avg_size if avg_size > 0 else 1.0

        if skew_ratio >= self.skew_ratio_fail:
            status = "FAIL"
            recommendation = (
                f"Partition '{max_part}' is {skew_ratio:.1f}x larger than average. "
                f"This causes severe task skew in Spark jobs. "
                f"Consider re-partitioning by a higher cardinality column, "
                f"or use salting if this is a hot key."
            )
        elif skew_ratio >= self.skew_ratio_warn:
            status = "WARN"
            recommendation = (
                f"Partition '{max_part}' is {skew_ratio:.1f}x larger than average. "
                f"Monitor — may cause slow tasks in large aggregations."
            )
        else:
            status = "PASS"
            recommendation = ""

        parts_display = {k: f"{v/1024:.1f} KB" for k, v in partition_sizes.items()}

        return CheckResult(
            check_name    = self.name,
            status        = status,
            metric_value  = round(skew_ratio, 2),
            threshold     = self.skew_ratio_fail,
            message       = (f"Skew ratio: {skew_ratio:.1f}x "
                             f"(largest: '{max_part}' at {max_size/1024:.1f} KB, "
                             f"avg: {avg_size/1024:.1f} KB)"),
            recommendation= recommendation,
            details       = {"partition_sizes": parts_display,
                             "skew_ratio": round(skew_ratio, 2),
                             "largest_partition": max_part}
        )


# ── Check 6: Schema drift ─────────────────────────────────────────────────────

class SchemaDriftCheck(HealthCheck):
    """
    Compares current schema against an expected/baseline schema.
    Schema changes without notice = downstream job failures.
    In production: compare against a schema registry or stored baseline.
    """
    name = "Schema Drift Check"

    def __init__(self, expected_columns: Optional[List[str]] = None):
        self.expected_columns = expected_columns  # None = auto-baseline first run

    def run(self, spark: SparkSession, table_path: str,
            df: DataFrame) -> CheckResult:
        current_cols = set(df.columns)

        if self.expected_columns is None:
            return CheckResult(
                check_name    = self.name,
                status        = "PASS",
                metric_value  = 0,
                threshold     = 0,
                message       = f"Schema baselined: {sorted(current_cols)}",
                recommendation= "Set expected_columns to enable drift detection",
                details       = {"current_columns": sorted(current_cols)}
            )

        expected = set(self.expected_columns)
        added    = current_cols - expected
        dropped  = expected - current_cols

        if dropped:
            status = "FAIL"
            recommendation = (
                f"Columns dropped: {sorted(dropped)}. "
                f"Downstream jobs reading these columns will fail. "
                f"Investigate schema change in upstream producer."
            )
        elif added:
            status = "WARN"
            recommendation = (
                f"New columns added: {sorted(added)}. "
                f"Verify downstream consumers handle new columns gracefully."
            )
        else:
            status = "PASS"
            recommendation = ""

        drift_count = len(added) + len(dropped)

        return CheckResult(
            check_name    = self.name,
            status        = status,
            metric_value  = drift_count,
            threshold     = 0,
            message       = (f"Schema matches expected" if drift_count == 0
                             else f"{len(added)} columns added, {len(dropped)} dropped"),
            recommendation= recommendation,
            details       = {"added_columns":   sorted(added),
                             "dropped_columns": sorted(dropped),
                             "current_columns": sorted(current_cols)}
        )
