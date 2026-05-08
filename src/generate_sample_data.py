"""
generate_sample_data.py
Creates sample Parquet tables with intentional health issues.
In production these would be Delta/Iceberg tables — same patterns apply.
"""
import os, shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, rand, when, current_timestamp, expr

print("Starting data generation...")

spark = (SparkSession.builder
    .appName("DataGen").master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.driver.memory", "2g")
    .config("spark.ui.enabled", "false")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

BASE = "/Users/rishabhkhanna/Downloads/lakehouse-monitor/data"
if os.path.exists(BASE): shutil.rmtree(BASE)
os.makedirs(BASE)

# 1. Healthy table
print("  Creating healthy_table...")
(spark.range(50_000)
    .withColumn("user_id",    (col("id") % 10_000).cast("string"))
    .withColumn("event_type", when(col("id") % 3 == 0, "click")
                              .when(col("id") % 3 == 1, "view").otherwise("purchase"))
    .withColumn("revenue",    (rand() * 1000).cast("double"))
    .withColumn("region",     when(col("id") % 4 == 0, "APAC")
                              .when(col("id") % 4 == 1, "EMEA")
                              .when(col("id") % 4 == 2, "AMER").otherwise("LATAM"))
    .withColumn("created_at", current_timestamp())
    .repartition(4)
    .write.partitionBy("region").mode("overwrite").parquet(f"{BASE}/healthy_table"))

# 2. Small files table — 80 tiny writes
print("  Creating small_files_table (80 tiny writes)...")
for i in range(80):
    (spark.range(200)
        .withColumn("batch_id",   lit(i))
        .withColumn("user_id",    (col("id") % 500).cast("string"))
        .withColumn("amount",     (rand() * 100).cast("double"))
        .withColumn("created_at", current_timestamp())
        .coalesce(1)
        .write.mode("append").parquet(f"{BASE}/small_files_table"))

# 3. Stale table — uses old timestamp in data
print("  Creating stale_table...")
(spark.range(10_000)
    .withColumn("product_id",   (col("id") % 1000).cast("string"))
    .withColumn("sales",        (rand() * 500).cast("double"))
    .withColumn("category",     when(col("id") % 2 == 0, "electronics").otherwise("clothing"))
    .withColumn("last_updated", lit("2024-01-15 00:00:00").cast("timestamp"))
    .repartition(2)
    .write.mode("overwrite").parquet(f"{BASE}/stale_table"))

# Make stale_table actually old by backdating its file mtime
import time
stale_time = time.time() - (50 * 3600)  # 50 hours ago
for root, _, files in os.walk(f"{BASE}/stale_table"):
    for f in files:
        fp = os.path.join(root, f)
        os.utime(fp, (stale_time, stale_time))

# 4. High-nulls table
print("  Creating nulls_table...")
(spark.range(30_000)
    .withColumn("order_id",    col("id").cast("string"))
    .withColumn("customer_id", when(rand() > 0.45, (col("id") % 5000).cast("string")).otherwise(lit(None)))
    .withColumn("amount",      when(rand() > 0.30, (rand() * 200).cast("double")).otherwise(lit(None)))
    .withColumn("status",      when(rand() > 0.05, lit("completed")).otherwise(lit(None)))
    .withColumn("created_at",  current_timestamp())
    .repartition(3)
    .write.mode("overwrite").parquet(f"{BASE}/nulls_table"))

# 5. Skewed table — 90% data in one partition
print("  Creating skewed_table...")
(spark.range(40_000)
    .withColumn("country", when(col("id") % 10 != 0, lit("IN")).otherwise(lit("US")))
    .withColumn("revenue", (rand() * 1000).cast("double"))
    .withColumn("created_at", current_timestamp())
    .write.partitionBy("country").mode("overwrite").parquet(f"{BASE}/skewed_table"))

spark.stop()
print("\nData generation complete.")
print("\nTables created:")
for t in ["healthy_table","small_files_table","stale_table","nulls_table","skewed_table"]:
    fc = sum(1 for r,_,fs in os.walk(f"{BASE}/{t}") for f in fs if f.endswith(".parquet"))
    sz = sum(os.path.getsize(os.path.join(r,f)) for r,_,fs in os.walk(f"{BASE}/{t}") for f in fs)
    print(f"  {t:<25} {fc:>4} parquet files   {sz/1024:.0f} KB")
