"""
main.py — Entrypoint for Lakehouse Health Monitor.
Usage: python main.py
"""
import sys, os
sys.path.insert(0, os.path.dirname(__file__))

from pyspark.sql import SparkSession
from monitor import LakehouseMonitor
from reporters.reporters import ConsoleReporter, JsonReporter

def build_spark():
    return (SparkSession.builder
        .appName("LakehouseHealthMonitor").master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .getOrCreate())

def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    BASE_PATH   = "/Users/rishabhkhanna/Downloads/lakehouse-monitor/data"
    OUTPUT_PATH = "/Users/rishabhkhanna/Downloads/lakehouse-monitor/output/health_report.json"
    reports = LakehouseMonitor(spark, base_path=BASE_PATH).run()
    ConsoleReporter().print(reports)
    JsonReporter().write(reports, OUTPUT_PATH)
    spark.stop()
    has_failures = any(r.overall == "FAIL" for r in reports)
    sys.exit(1 if has_failures else 0)

if __name__ == "__main__":
    main()
