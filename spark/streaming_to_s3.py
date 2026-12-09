
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    to_date
)


# 1. AWS S3 Configuration

BUCKET_NAME = "smart-city-datalake-2026-001"

RAW_PATH = f"s3a://{BUCKET_NAME}/raw/events/"

CHECKPOINT_PATH = "/app/checkpoints/raw_streaming"


spark = (
    SparkSession.builder
    .appName("SmartCityS3Streaming")

    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )

    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "s3.ap-southeast-2.amazonaws.com"
    )

    .config(
        "spark.hadoop.fs.s3a.endpoint.region",
        "ap-southeast-2"
    )

    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"
    )

    .config("spark.sql.session.timeZone", "UTC")

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3. Kafka Configuration

KAFKA_SERVER = "localhost:9092"

TOPICS = (
    "vehicle_data,"
    "gps_data,"
    "traffic_data,"
    "weather_data,"
    "emergency_data"
)


# 4. Read Data from Kafka

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", TOPICS)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 1000)
    .load()
)


# 5. Extract Raw Data and Metadata

raw_df = kafka_df.select(
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    col("key").cast("string").alias("message_key"),
    col("value").cast("string").alias("json_data"),
    current_timestamp().alias("ingestion_timestamp")
)

raw_df = raw_df.withColumn(
    "ingestion_date",
    to_date(col("ingestion_timestamp"))
)


# 6. Write Data to AWS S3

query = (
    raw_df.writeStream
    .format("json")
    .outputMode("append")
    .option("path", RAW_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .partitionBy("topic", "ingestion_date")
    .trigger(availableNow=True)
    .start()
)


# 7. Monitor Streaming

print("=" * 60)
print("Smart City S3 Streaming Started")
print(f"Raw Data Path: {RAW_PATH}")
print(f"Checkpoint: {CHECKPOINT_PATH}")
print("=" * 60)

try:
    query.awaitTermination()
    print("Available Kafka data saved successfully.")

except KeyboardInterrupt:
    print("Stopping streaming pipeline...")

finally:
    query.stop()
    spark.stop()
