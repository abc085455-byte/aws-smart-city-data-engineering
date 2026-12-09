
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    initcap,
    lit,
    when,
    to_date,
    hour,
    current_timestamp,
    coalesce,
    isnan
)


# =====================================================
# 1. AWS S3 Configuration
# =====================================================

BUCKET_NAME = "smart-city-datalake-2026-001"

BRONZE_PATH = f"s3a://{BUCKET_NAME}/bronze/"
SILVER_PATH = f"s3a://{BUCKET_NAME}/silver/"


# =====================================================
# 2. Create Spark Session
# =====================================================

spark = (
    SparkSession.builder
    .appName("SmartCityBronzeToSilver")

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

    .config("spark.sql.shuffle.partitions", "4")

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# =====================================================
# 3. Define Topics
# =====================================================

ALL_TOPICS = [
    "vehicle_data",
    "gps_data",
    "traffic_data",
    "weather_data",
    "emergency_data"
]

# True: Process only remaining datasets
# False: Process all five datasets

RESUME_MODE = False

if RESUME_MODE:
    TOPICS = [
        "weather_data",
        "emergency_data"
    ]
else:
    TOPICS = ALL_TOPICS


# =====================================================
# 4. Common Validation Functions
# =====================================================

def not_empty(column_name):

    return (
        col(column_name).isNotNull()
        & (trim(col(column_name)) != "")
    )


def valid_number(column_name, minimum, maximum):

    return (
        col(column_name).isNotNull()
        & (~isnan(col(column_name)))
        & col(column_name).between(minimum, maximum)
    )


# =====================================================
# 5. Initialize Data Quality Report
# =====================================================

quality_report = []

print("=" * 60)
print("BRONZE TO SILVER PIPELINE STARTED")
print("=" * 60)

print(f"Resume Mode: {RESUME_MODE}")
print(f"Topics to process: {TOPICS}")


# =====================================================
# 6. Process Bronze Tables
# =====================================================

for topic in TOPICS:

    print("\n" + "=" * 60)
    print(f"Processing: {topic}")
    print("=" * 60)

    # Read Bronze Parquet data

    bronze_df = spark.read.parquet(
        f"{BRONZE_PATH}{topic}/"
    )

    bronze_df.cache()

    total_records = bronze_df.count()


    # -------------------------------------------------
    # Identify primary event ID
    # -------------------------------------------------

    id_column = (
        "incident_id"
        if topic == "emergency_data"
        else "event_id"
    )


    # -------------------------------------------------
    # Normalize common text columns
    # -------------------------------------------------

    df = (
        bronze_df
        .withColumn(
            id_column,
            trim(col(id_column))
        )
        .withColumn(
            "city",
            initcap(trim(col("city")))
        )
    )


    # -------------------------------------------------
    # Normalize location for non-weather datasets
    # Weather data does not contain location
    # -------------------------------------------------

    if topic != "weather_data":

        df = df.withColumn(
            "location",
            initcap(trim(col("location")))
        )


    # -------------------------------------------------
    # Common validation rules
    # -------------------------------------------------

    valid_condition = (
        not_empty(id_column)
        & not_empty("city")
        & col("event_timestamp").isNotNull()
    )


    # Location is required for non-weather datasets

    if topic != "weather_data":

        valid_condition = (
            valid_condition
            & not_empty("location")
        )


    # =================================================
    # 7. Topic-Specific Transformations
    # =================================================

    # -------------------------------------------------
    # Vehicle Data
    # -------------------------------------------------

    if topic == "vehicle_data":

        valid_condition = (
            valid_condition
            & not_empty("vehicle_id")
            & valid_number("speed", 0, 200)
            & valid_number("fuel_level", 0, 100)
        )

        df = (
            df.withColumn(
                "vehicle_type",
                initcap(trim(col("vehicle_type")))
            )
            .withColumn(
                "speed_status",
                when(col("speed") > 100, "High Speed")
                .when(col("speed") >= 60, "Normal Speed")
                .otherwise("Low Speed")
            )
            .withColumn(
                "fuel_status",
                when(col("fuel_level") < 20, "Low Fuel")
                .otherwise("Normal Fuel")
            )
        )


    # -------------------------------------------------
    # GPS Data
    # -------------------------------------------------

    elif topic == "gps_data":

        valid_condition = (
            valid_condition
            & not_empty("vehicle_id")
            & valid_number("latitude", -90, 90)
            & valid_number("longitude", -180, 180)
            & valid_number("speed", 0, 200)
        )

        df = df.withColumn(
            "movement_status",
            when(col("speed") == 0, "Stopped")
            .otherwise("Moving")
        )


    # -------------------------------------------------
    # Traffic Data
    # -------------------------------------------------

    elif topic == "traffic_data":

        valid_condition = (
            valid_condition
            & not_empty("camera_id")
            & col("vehicle_count").isNotNull()
            & (col("vehicle_count") >= 0)
        )

        df = (
            df.withColumn(
                "congestion_level",
                initcap(trim(col("congestion_level")))
            )
            .withColumn(
                "traffic_status",
                when(col("vehicle_count") >= 100, "Heavy")
                .when(col("vehicle_count") >= 50, "Moderate")
                .otherwise("Light")
            )
        )


    # -------------------------------------------------
    # Weather Data
    # -------------------------------------------------

    elif topic == "weather_data":

        valid_condition = (
            valid_condition
            & not_empty("sensor_id")
            & valid_number("humidity", 0, 100)
            & valid_number("temperature", -50, 60)
            & valid_number("wind_speed", 0, 300)
        )

        df = (
            df.withColumn(
                "weather_condition",
                initcap(trim(col("weather_condition")))
            )
            .withColumn(
                "temperature_status",
                when(col("temperature") >= 35, "Hot")
                .when(col("temperature") <= 15, "Cold")
                .otherwise("Moderate")
            )
        )


    # -------------------------------------------------
    # Emergency Data
    # -------------------------------------------------

    elif topic == "emergency_data":

        df = (
            df.withColumn(
                "severity",
                initcap(trim(col("severity")))
            )
            .withColumn(
                "incident_type",
                initcap(trim(col("incident_type")))
            )
        )

        valid_condition = (
            valid_condition
            & not_empty("incident_type")
            & col("severity").isin(
                "Low",
                "Medium",
                "High",
                "Critical"
            )
        )

        df = df.withColumn(
            "priority",
            when(col("severity") == "Critical", 1)
            .when(col("severity") == "High", 2)
            .when(col("severity") == "Medium", 3)
            .otherwise(4)
        )


    # =================================================
    # 8. Separate Valid and Invalid Records
    # =================================================

    valid_condition = coalesce(
        valid_condition,
        lit(False)
    )

    valid_df = df.filter(valid_condition)

    rejected_df = df.filter(~valid_condition)

    valid_df.cache()

    valid_count = valid_df.count()

    rejected_count = total_records - valid_count


    # =================================================
    # 9. Save Invalid Records to Quarantine
    # =================================================

    quarantine_path = (
        f"{SILVER_PATH}quarantine/{topic}/"
    )

    (
        rejected_df
        .withColumn(
            "rejection_reason",
            lit("Failed data quality validation")
        )
        .write
        .mode("overwrite")
        .format("parquet")
        .option("compression", "snappy")
        .save(quarantine_path)
    )

    print(f"Quarantine records: {rejected_count}")


    # =================================================
    # 10. Remove Duplicate Records
    # =================================================

    clean_df = valid_df.dropDuplicates(
        [id_column]
    )


    # =================================================
    # 11. Timestamp Enrichment
    # =================================================

    clean_df = (
        clean_df
        .withColumn(
            "event_date",
            to_date(col("event_timestamp"))
        )
        .withColumn(
            "event_hour",
            hour(col("event_timestamp"))
        )
        .withColumn(
            "silver_processing_timestamp",
            current_timestamp()
        )
        .withColumn(
            "data_quality_status",
            lit("VALID")
        )
    )


    # =================================================
    # 12. Remove Unnecessary Columns
    # =================================================

    clean_df = clean_df.drop(
        "json_data",
        "timestamp",
        "message_key"
    )

    clean_df.cache()

    clean_count = clean_df.count()

    duplicate_count = valid_count - clean_count


    # =================================================
    # 13. Write Clean Parquet Data to S3
    # =================================================

    output_path = f"{SILVER_PATH}{topic}/"

    (
        clean_df.write
        .mode("overwrite")
        .format("parquet")
        .option("compression", "snappy")
        .partitionBy("event_date")
        .save(output_path)
    )


    # =================================================
    # 14. Calculate Data Quality Metrics
    # =================================================

    quality_percentage = (
        round((clean_count / total_records) * 100, 2)
        if total_records > 0
        else 0
    )

    quality_report.append({
        "topic": topic,
        "bronze_records": total_records,
        "invalid_records": rejected_count,
        "duplicate_records": duplicate_count,
        "silver_records": clean_count,
        "quality_percentage": quality_percentage
    })


    # =================================================
    # 15. Display Topic Data Quality Report
    # =================================================

    print("\n" + "-" * 60)

    print(f"Topic: {topic}")

    print(f"Total Bronze Records: {total_records}")

    print(f"Invalid Records: {rejected_count}")

    print(f"Duplicate Records: {duplicate_count}")

    print(f"Clean Silver Records: {clean_count}")

    print(f"Data Quality: {quality_percentage}%")

    print(f"Saved To: {output_path}")

    print("-" * 60)

    clean_df.show(5, truncate=False)

    clean_df.printSchema()


    # =================================================
    # 16. Release Cached Data
    # =================================================

    clean_df.unpersist()

    valid_df.unpersist()

    bronze_df.unpersist()


# =====================================================
# 17. Final Data Quality Summary
# =====================================================

print("\n" + "=" * 60)
print("FINAL DATA QUALITY REPORT")
print("=" * 60)

if quality_report:

    report_df = spark.createDataFrame(
        quality_report
    )

    report_df.select(
        "topic",
        "bronze_records",
        "invalid_records",
        "duplicate_records",
        "silver_records",
        "quality_percentage"
    ).show(truncate=False)


total_bronze = sum(
    item["bronze_records"]
    for item in quality_report
)

total_invalid = sum(
    item["invalid_records"]
    for item in quality_report
)

total_duplicates = sum(
    item["duplicate_records"]
    for item in quality_report
)

total_silver = sum(
    item["silver_records"]
    for item in quality_report
)

print(f"Total Bronze Records: {total_bronze}")
print(f"Total Invalid Records: {total_invalid}")
print(f"Total Duplicate Records: {total_duplicates}")
print(f"Total Silver Records: {total_silver}")


# =====================================================
# 18. Finish Pipeline
# =====================================================

print("\n" + "=" * 60)
print("BRONZE TO SILVER PIPELINE COMPLETED")
print("=" * 60)

spark.stop()
