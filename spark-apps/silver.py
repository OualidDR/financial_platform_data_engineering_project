# spark/silver.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, round as spark_round, lag
from pyspark.sql.window import Window

# ── Spark Session ───────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("SilverLayer") \
    .master("spark://spark-master:7077") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── Read Bronze (batch for now, or use readStream for true streaming) ──
# For simplicity, we'll do a batch job that you can schedule via Airflow later
print("📖 Reading Bronze data from MinIO...")
df_bronze = spark.read.parquet("s3a://bronze/stocks/")

# ── Enrichments ────────────────────────────────────────────────────────
# 1. Trade value
df_silver = df_bronze.withColumn(
    "trade_value",
    spark_round(col("price") * col("volume"), 2)
)

# 2. Daily return (using window function per symbol, ordered by timestamp)
window_spec = Window.partitionBy("symbol").orderBy("timestamp")
df_silver = df_silver.withColumn(
    "prev_price",
    lag("price", 1).over(window_spec)
)
df_silver = df_silver.withColumn(
    "daily_return",
    spark_round((col("price") - col("prev_price")) / col("prev_price") * 100, 2)
)

# 3. Add processing timestamp
df_silver = df_silver.withColumn("processed_at", current_timestamp())

# Select final columns
df_silver = df_silver.select(
    "symbol",
    "price",
    "volume",
    "timestamp",
    "trade_value",
    "daily_return",
    "processed_at"
)

# ── Write to MinIO (Silver bucket) ───────────────────────────────────
print("💾 Writing Silver data to MinIO...")
df_silver.write \
    .mode("append") \
    .parquet("s3a://silver/stocks/")

print("✅ Silver layer complete!")
print(f"Records processed: {df_silver.count()}")

# Show sample
df_silver.show(10, truncate=False)
