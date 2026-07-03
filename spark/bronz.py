# spark/bronze.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# ── Spark Session with Kafka + MinIO (S3A) ─────────────────────────────
spark = SparkSession.builder \
    .appName("BronzeLayer") \
    .master("spark://spark-master:7077") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── Schema for incoming JSON ───────────────────────────────────────────
schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("volume", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# ── Read from Kafka ────────────────────────────────────────────────────
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "stock_prices") \
    .option("startingOffsets", "earliest") \
    .load()

# Kafka gives us: key, value, topic, partition, offset, timestamp, timestampType
# We only care about `value` (the JSON payload)
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_str")

df_json = df_parsed.withColumn("data", from_json(col("json_str"), schema))

# Flatten + add metadata
df_bronze = df_json.select(
    col("data.symbol"),
    col("data.price"),
    col("data.volume"),
    col("data.timestamp"),
    current_timestamp().alias("ingestion_time")
).dropna()  # Remove rows with nulls

# ── Write to MinIO (Bronze bucket) as Parquet ────────────────────────
query = df_bronze.writeStream \
    .format("parquet") \
    .option("path", "s3a://bronze/stocks/") \
    .option("checkpointLocation", "s3a://bronze/checkpoints/stocks/") \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .start()

print("✅ Bronze layer streaming started...")
print("Writing to: s3a://bronze/stocks/")
query.awaitTermination()
