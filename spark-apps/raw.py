# spark/raw.py
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RawLayer") \
    .master("spark://spark-master:7077") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Lire depuis Kafka — valeur brute uniquement
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "stock_prices") \
    .option("startingOffsets", "earliest") \
    .load()

# Garder le message exactement comme Kafka le reçoit
# value = le JSON brut en bytes → on le cast en string, c'est tout
df_raw_clean = df_raw.selectExpr(
    "CAST(value AS STRING) as raw_message",
    "topic",
    "partition",
    "offset",
    "timestamp as kafka_timestamp"
)

# Écrire dans MinIO raw/ sans aucune transformation
query = df_raw_clean.writeStream \
    .format("parquet") \
    .option("path", "s3a://raw/stocks/") \
    .option("checkpointLocation", "s3a://raw/checkpoints/stocks/") \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .start()

print("✅ Raw layer streaming started...")
print("Writing to: s3a://raw/stocks/")
query.awaitTermination()
