
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
    lit,
    to_timestamp
)

# 1. AWS S3 configuration

BUCKET_NAME = "smart-city-datalake-2026-001"

RAW_PATH = f"s3a://{BUCKET_NAME}/raw/events/"
BRONZE_PATH = f"s3a://{BUCKET_NAME}/bronze/"


# 2. Create Spark session

spark = (
    SparkSession.builder
    .appName("SmartCityRawToBronze")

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


# 3. Define schemas for all five Kafka topics

schemas = {

    "vehicle_data": """
        event_id STRING,
        vehicle_id STRING,
        city STRING,
        vehicle_type STRING,
        speed DOUBLE,
        fuel_level DOUBLE,
        location STRING,
        timestamp STRING
    """,

    "gps_data": """
        event_id STRING,
        vehicle_id STRING,
        city STRING,
        latitude DOUBLE,
        longitude DOUBLE,
        speed DOUBLE,
        location STRING,
        timestamp STRING
    """,

    "traffic_data": """
        event_id STRING,
        camera_id STRING,
        city STRING,
        location STRING,
        vehicle_count INTEGER,
        congestion_level STRING,
        timestamp STRING
    """,

    "weather_data": """
        event_id STRING,
        sensor_id STRING,
        city STRING,
        temperature DOUBLE,
        humidity DOUBLE,
        wind_speed DOUBLE,
        weather_condition STRING,
        timestamp STRING
    """,

    "emergency_data": """
        incident_id STRING,
        city STRING,
        incident_type STRING,
        location STRING,
        severity STRING,
        timestamp STRING
    """
}


# 4. Read raw JSON data from S3

raw_df = (
    spark.read
    .format("json")
    .load(RAW_PATH)
)

raw_df.cache()

print("=" * 60)
print("RAW TO BRONZE PIPELINE STARTED")
print("=" * 60)

print("Total raw records:", raw_df.count())

raw_df.printSchema()


# 5. Process each Kafka topic separately

for topic_name, schema in schemas.items():

    print("=" * 60)
    print(f"Processing topic: {topic_name}")

    topic_df = raw_df.filter(
        col("topic") == topic_name
    )

    record_count = topic_df.count()

    if record_count == 0:
        print(f"No records found for {topic_name}")
        continue

    # Parse original JSON payload

    parsed_df = topic_df.withColumn(
        "parsed_data",
        from_json(col("json_data"), schema)
    )

    # Extract individual columns and metadata

    bronze_df = parsed_df.select(
        "parsed_data.*",
        "topic",
        "partition",
        "offset",
        "message_key",
        "kafka_timestamp",
        "ingestion_timestamp",
        "ingestion_date",
        "json_data"
    )

    # Convert timestamp columns

    bronze_df = (
        bronze_df
        .withColumn(
            "event_timestamp",
            to_timestamp(col("timestamp"))
        )
        .withColumn(
            "kafka_timestamp",
            to_timestamp(col("kafka_timestamp"))
        )
        .withColumn(
            "ingestion_timestamp",
            to_timestamp(col("ingestion_timestamp"))
        )
        .withColumn(
            "bronze_processing_timestamp",
            current_timestamp()
        )
        .withColumn(
            "source_system",
            lit("smart_city_kafka")
        )
    )

    # Bronze destination

    output_path = f"{BRONZE_PATH}{topic_name}/"

    # Write structured Parquet data to S3

    (
        bronze_df.write
        .mode("overwrite")
        .format("parquet")
        .option("compression", "snappy")
        .partitionBy("ingestion_date")
        .save(output_path)
    )

    print(f"Records processed: {record_count}")
    print(f"Saved to: {output_path}")

    bronze_df.show(5, truncate=False)

    bronze_df.printSchema()


# 6. Finish processing

raw_df.unpersist()

print("=" * 60)
print("RAW TO BRONZE PIPELINE COMPLETED")
print("=" * 60)

spark.stop()
