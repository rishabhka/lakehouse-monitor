"""
monitor.py — Core orchestration engine.
Discovers tables, runs all checks, collects results.
"""
import os
from datetime import datetime
from typing import List, Optional
from pyspark.sql import SparkSession
from checks.health_checks import (
    HealthCheck, TableHealthReport,
    SmallFilesCheck, NullRateCheck, FreshnessCheck,
    RowCountCheck, PartitionSkewCheck, SchemaDriftCheck
)

class LakehouseMonitor:
    DEFAULT_CHECKS = [
        SmallFilesCheck(warn_threshold=50,  fail_threshold=100),
        NullRateCheck(warn_threshold=0.10,  fail_threshold=0.30),
        FreshnessCheck(warn_hours=24,        fail_hours=48),
        RowCountCheck(min_rows=1000),
        PartitionSkewCheck(skew_ratio_warn=3.0, skew_ratio_fail=10.0),
        SchemaDriftCheck(expected_columns=None),
    ]

    def __init__(self, spark, base_path, checks=None, table_names=None):
        self.spark       = spark
        self.base_path   = base_path
        self.checks      = checks or self.DEFAULT_CHECKS
        self.table_names = table_names

    def _discover_tables(self):
        tables = []
        for entry in os.scandir(self.base_path):
            if entry.is_dir():
                has_parquet = any(
                    f.endswith(".parquet")
                    for _, _, files in os.walk(entry.path) for f in files
                )
                if has_parquet:
                    tables.append(entry.name)
        return sorted(tables)

    def _check_table(self, table_name):
        table_path = os.path.join(self.base_path, table_name)
        df = self.spark.read.parquet(table_path)
        results = []
        for check in self.checks:
            try:
                result = check.run(self.spark, table_path, df)
                results.append(result)
            except Exception as e:
                from checks.health_checks import CheckResult
                results.append(CheckResult(
                    check_name=check.name, status="WARN",
                    metric_value=0, threshold=0,
                    message=f"Check error: {str(e)[:80]}",
                    recommendation="Investigate check configuration"
                ))
        return TableHealthReport(
            table_name=table_name, table_path=table_path,
            checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            results=results
        ).compute_overall()

    def run(self):
        table_names = self.table_names or self._discover_tables()
        print(f"\n{'='*62}")
        print(f"  LAKEHOUSE HEALTH MONITOR")
        print(f"  Base path : {self.base_path}")
        print(f"  Tables    : {len(table_names)}  |  Checks per table: {len(self.checks)}")
        print(f"  Started   : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'='*62}\n")
        reports = []
        for name in table_names:
            print(f"  Scanning: {name:<28}", end=" ", flush=True)
            report = self._check_table(name)
            reports.append(report)
            icon = {"PASS":"✅","WARN":"⚠️ ","FAIL":"❌"}.get(report.overall,"?")
            print(f"{icon} {report.overall}")
        return reports
