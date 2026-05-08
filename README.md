# Lakehouse Health Monitor

Automated health monitoring tool for data lakehouse tables built with **PySpark**.  
Detects small files, stale data, null rate anomalies, partition skew, and schema drift — and generates actionable remediation recommendations.

---

## Motivation

At Dell Technologies I maintain a Medallion Lakehouse processing **50M+ events/day** on Apache Iceberg. In production we regularly hit:

- Streaming writes accumulating **200,000+ small files** causing query degradation
- Upstream pipeline failures leaving tables **stale for hours** past SLA
- Schema changes breaking downstream jobs silently
- Skewed partitions causing one Spark executor to do **90% of the work**

This project productionizes those fixes into a reusable, extensible monitoring framework.  
In production this runs as a scheduled **Airflow DAG** after every pipeline execution.

---

## Architecture

```
data/                          (Parquet / Delta / Iceberg tables)
  └── table_1/
  └── table_2/
        ↓
LakehouseMonitor               (discovers tables, orchestrates checks)
        ↓
  ┌─────────────────────────────────────────────┐
  │  SmallFilesCheck    │  file count per table  │
  │  NullRateCheck      │  null % per column     │
  │  FreshnessCheck     │  hours since last write│
  │  RowCountCheck      │  minimum row threshold │
  │  PartitionSkewCheck │  largest/avg ratio     │
  │  SchemaDriftCheck   │  vs expected schema    │
  └─────────────────────────────────────────────┘
        ↓
  ConsoleReporter    →   colour-coded terminal output
  JsonReporter       →   output/health_report.json  (Grafana / CI/CD)
```

**Design pattern:** Strategy pattern — each check is an independent class implementing `HealthCheck.run()`. Adding a new check requires zero changes to the monitor core.

---

## Health Checks

| Check | WARN | FAIL | What it detects |
|---|---|---|---|
| Small Files | > 50 files | > 100 files | Streaming write accumulation |
| Null Rate | > 10% | > 30% | Upstream data quality issues |
| Freshness | > 24 hours | > 48 hours | Broken pipeline / missed SLA |
| Row Count | — | < min threshold | Empty table / partial failure |
| Partition Skew | > 3x avg | > 10x avg | Hot key causing executor imbalance |
| Schema Drift | new columns | dropped columns | Breaking schema changes |

---

## Tech Stack

- **PySpark 3.5** — distributed data processing
- **Apache Parquet** — table storage format  
  *(production equivalent: Apache Iceberg with `rewriteDataFiles` + `expire_snapshots`)*
- **Python 3.10+**
- **Docker Compose** — local Kafka for streaming extension

---

## Project Structure

```
lakehouse-monitor/
├── src/
│   ├── main.py                      # entrypoint
│   ├── monitor.py                   # orchestration engine
│   ├── generate_sample_data.py      # creates test tables with issues
│   ├── checks/
│   │   └── health_checks.py         # all 6 check classes
│   └── reporters/
│       └── reporters.py             # ConsoleReporter + JsonReporter
├── output/
│   └── health_report.json           # generated report
├── requirements.txt
└── README.md
```

---

## Quickstart

```bash
# 1. Clone and install
git clone https://github.com/your-username/lakehouse-monitor
cd lakehouse-monitor
pip install -r requirements.txt

# 2. Generate sample tables with baked-in health issues
python src/generate_sample_data.py

# 3. Run the monitor
python src/main.py
```

---

## Sample Output

```
==============================================================
  LAKEHOUSE HEALTH MONITOR
  Tables    : 5  |  Checks per table: 6
==============================================================

  Scanning: healthy_table          ✅ PASS
  Scanning: nulls_table            ❌ FAIL
  Scanning: skewed_table           ✅ PASS
  Scanning: small_files_table      ⚠️  WARN
  Scanning: stale_table            ❌ FAIL

  LAKEHOUSE HEALTH REPORT — SUMMARY
  ✅ PASS  : 2
  ⚠️  WARN  : 1
  ❌ FAIL  : 2

  ACTION ITEMS
  [FAIL] nulls_table — Null Rate Check
  customer_id has 45.2% nulls. Investigate upstream producer.

  [WARN] small_files_table — Small Files Check
  80 files detected. Schedule OPTIMIZE during off-peak hours.

  [FAIL] stale_table — Freshness Check
  Table not updated in 50 hours. Check Airflow DAG for failures.
```

---

## JSON Report (for Grafana / CI-CD)

```json
{
  "summary": {
    "total_tables": 5,
    "passed": 2,
    "warned": 1,
    "failed": 2,
    "overall": "FAIL"
  },
  "tables": [...]
}
```

Exit code `1` if any FAIL exists — enables **pipeline gating** in CI/CD:

```yaml
# Airflow task example
run_health_monitor >> fail_pipeline_if_unhealthy
```

---

## Extending — Add a New Check in 3 Steps

```python
# 1. Create a new class in checks/health_checks.py
class DuplicateRowCheck(HealthCheck):
    name = "Duplicate Row Check"

    def run(self, spark, table_path, df):
        total    = df.count()
        distinct = df.distinct().count()
        dup_rate = (total - distinct) / total if total > 0 else 0
        status   = "FAIL" if dup_rate > 0.05 else "PASS"
        return CheckResult(
            check_name="Duplicate Row Check",
            status=status,
            metric_value=round(dup_rate, 4),
            threshold=0.05,
            message=f"{dup_rate*100:.1f}% duplicate rows",
            recommendation="Run deduplication job" if status == "FAIL" else ""
        )

# 2. Add to monitor's DEFAULT_CHECKS list
# 3. Done — zero other changes needed
```

---

## Production Equivalent (Iceberg)

This project uses Parquet for portability. In production on Apache Iceberg, the remediation commands are:

```python
# Small files — Iceberg compaction
spark.sql("""
    CALL catalog.system.rewrite_data_files(
        table => 'db.table_name',
        options => map('target-file-size-bytes', '134217728')
    )
""")

# Expire old snapshots
spark.sql("""
    CALL catalog.system.expire_snapshots(
        table => 'db.table_name',
        older_than => TIMESTAMP '2024-01-01 00:00:00'
    )
""")
```

---

## What I Learned / Key Engineering Decisions

**Why Strategy pattern for checks?**  
Each check evolves independently. A null rate threshold for a finance table is different from a clickstream table. Strategy pattern lets you pass a custom check list per table without modifying the engine.

**Why filesystem mtime for freshness?**  
In production you'd use the Delta/Iceberg transaction log timestamp. For a portable implementation, filesystem mtime is a reliable proxy — any write to the table updates file timestamps.

**Why exit code 1 on FAIL?**  
Enables CI/CD pipeline gating. If the health monitor runs as the first task in an Airflow DAG, downstream transformation jobs only run if the source tables are healthy. Prevents propagating bad data through the pipeline.

---

## Author

**Rishabh Khanna**  
Senior Data Engineer — Dell Technologies, Bangalore  
4.5 years building large-scale telemetry pipelines (50M+ events/day) on Apache Spark, Iceberg, Kafka, and Kubernetes.
