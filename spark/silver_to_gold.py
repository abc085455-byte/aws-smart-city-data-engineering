
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# =====================================================
# 1. AWS S3 Configuration
# =====================================================

BUCKET_NAME = "smart-city-datalake-2026-001"

SILVER_PATH = f"s3a://{BUCKET_NAME}/silver/"
GOLD_PATH = f"s3a://{BUCKET_NAME}/gold/"


# =====================================================
# 2. Create Spark Session
# =====================================================

spark = (
    SparkSession.builder
    .appName("SmartCitySilverToGold")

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

print("=" * 60)
print("SILVER TO GOLD PIPELINE STARTED")
print("=" * 60)


# =====================================================
# 3. Read Silver Tables
# =====================================================

vehicle_df = spark.read.parquet(
    f"{SILVER_PATH}vehicle_data/"
)

gps_df = spark.read.parquet(
    f"{SILVER_PATH}gps_data/"
)

traffic_df = spark.read.parquet(
    f"{SILVER_PATH}traffic_data/"
)

weather_df = spark.read.parquet(
    f"{SILVER_PATH}weather_data/"
)

emergency_df = spark.read.parquet(
    f"{SILVER_PATH}emergency_data/"
)

datasets = {
    "vehicle_data": vehicle_df,
    "gps_data": gps_df,
    "traffic_data": traffic_df,
    "weather_data": weather_df,
    "emergency_data": emergency_df
}

for name, df in datasets.items():

    df.cache()

    print(f"{name}: {df.count()} records")


# =====================================================
# 4. Reusable Gold Write Function
# =====================================================

def save_gold(df, table_name):

    output_path = f"{GOLD_PATH}{table_name}/"

    df = df.withColumn(
        "gold_processing_timestamp",
        F.current_timestamp()
    )

    df.cache()

    record_count = df.count()

    (
        df.write
        .mode("overwrite")
        .format("parquet")
        .option("compression", "snappy")
        .partitionBy("event_date")
        .save(output_path)
    )

    print("\n" + "=" * 60)
    print(f"GOLD TABLE: {table_name}")
    print(f"Total aggregated records: {record_count}")
    print(f"Saved To: {output_path}")
    print("=" * 60)

    df.show(10, truncate=False)

    df.unpersist()


# =====================================================
# 5. Vehicle Analytics
# =====================================================

vehicle_analytics = (
    vehicle_df
    .groupBy(
        "city",
        "location",
        "event_date",
        "event_hour"
    )
    .agg(
        F.count("*").alias("total_vehicle_events"),

        F.countDistinct("vehicle_id")
        .alias("unique_vehicles"),

        F.round(F.avg("speed"), 2)
        .alias("average_speed"),

        F.max("speed")
        .alias("maximum_speed"),

        F.min("speed")
        .alias("minimum_speed"),

        F.round(F.avg("fuel_level"), 2)
        .alias("average_fuel_level"),

        F.sum(
            F.when(
                F.col("speed_status") == "High Speed",
                1
            ).otherwise(0)
        ).alias("high_speed_events"),

        F.sum(
            F.when(
                F.col("fuel_status") == "Low Fuel",
                1
            ).otherwise(0)
        ).alias("low_fuel_alerts")
    )
)

save_gold(
    vehicle_analytics,
    "vehicle_analytics"
)


# =====================================================
# 6. GPS Analytics
# =====================================================

gps_analytics = (
    gps_df
    .groupBy(
        "city",
        "location",
        "event_date",
        "event_hour"
    )
    .agg(
        F.count("*")
        .alias("total_gps_events"),

        F.countDistinct("vehicle_id")
        .alias("unique_tracked_vehicles"),

        F.round(F.avg("speed"), 2)
        .alias("average_gps_speed"),

        F.sum(
            F.when(
                F.col("movement_status") == "Moving",
                1
            ).otherwise(0)
        ).alias("moving_events"),

        F.sum(
            F.when(
                F.col("movement_status") == "Stopped",
                1
            ).otherwise(0)
        ).alias("stopped_events")
    )
)

save_gold(
    gps_analytics,
    "gps_analytics"
)


# =====================================================
# 7. Traffic Analytics
# =====================================================

traffic_analytics = (
    traffic_df
    .groupBy(
        "city",
        "location",
        "event_date",
        "event_hour"
    )
    .agg(
        F.count("*")
        .alias("total_traffic_events"),

        F.countDistinct("camera_id")
        .alias("active_cameras"),

        F.sum("vehicle_count")
        .alias("sum_observed_vehicle_counts"),

        F.round(F.avg("vehicle_count"), 2)
        .alias("average_vehicle_count"),

        F.max("vehicle_count")
        .alias("peak_vehicle_count"),

        F.sum(
            F.when(
                F.col("traffic_status") == "Heavy",
                1
            ).otherwise(0)
        ).alias("heavy_traffic_events"),

        F.sum(
            F.when(
                F.col("congestion_level") == "High",
                1
            ).otherwise(0)
        ).alias("high_congestion_events")
    )
    .withColumn(
        "heavy_traffic_percentage",

        F.round(
            (
                F.col("heavy_traffic_events")
                / F.col("total_traffic_events")
            ) * 100,
            2
        )
    )
)

save_gold(
    traffic_analytics,
    "traffic_analytics"
)


# =====================================================
# 8. Weather Analytics
# Weather data has no location column
# =====================================================

weather_analytics = (
    weather_df
    .groupBy(
        "city",
        "event_date",
        "event_hour"
    )
    .agg(
        F.count("*")
        .alias("total_weather_events"),

        F.countDistinct("sensor_id")
        .alias("active_weather_sensors"),

        F.round(F.avg("temperature"), 2)
        .alias("average_temperature"),

        F.max("temperature")
        .alias("maximum_temperature"),

        F.min("temperature")
        .alias("minimum_temperature"),

        F.round(F.avg("humidity"), 2)
        .alias("average_humidity"),

        F.round(F.avg("wind_speed"), 2)
        .alias("average_wind_speed"),

        F.sum(
            F.when(
                F.col("weather_condition") == "Rainy",
                1
            ).otherwise(0)
        ).alias("rainy_events"),

        F.sum(
            F.when(
                F.col("temperature_status") == "Hot",
                1
            ).otherwise(0)
        ).alias("hot_weather_events")
    )
)

save_gold(
    weather_analytics,
    "weather_analytics"
)


# =====================================================
# 9. Emergency Analytics
# =====================================================

emergency_analytics = (
    emergency_df
    .groupBy(
        "city",
        "location",
        "event_date",
        "event_hour"
    )
    .agg(
        F.count("*")
        .alias("total_incidents"),

        F.sum(
            F.when(
                F.col("severity") == "Critical",
                1
            ).otherwise(0)
        ).alias("critical_incidents"),

        F.sum(
            F.when(
                F.col("severity") == "High",
                1
            ).otherwise(0)
        ).alias("high_severity_incidents"),

        F.sum(
            F.when(
                F.col("severity") == "Medium",
                1
            ).otherwise(0)
        ).alias("medium_severity_incidents"),

        F.sum(
            F.when(
                F.col("severity") == "Low",
                1
            ).otherwise(0)
        ).alias("low_severity_incidents"),

        F.sum(
            F.when(
                F.col("priority") <= 2,
                1
            ).otherwise(0)
        ).alias("high_priority_alerts")
    )
)

save_gold(
    emergency_analytics,
    "emergency_analytics"
)


# =====================================================
# 10. City Daily Summary
# =====================================================

vehicle_daily = (
    vehicle_df
    .groupBy("city", "event_date")
    .agg(
        F.count("*")
        .alias("total_vehicle_events"),

        F.countDistinct("vehicle_id")
        .alias("unique_vehicles"),

        F.round(F.avg("speed"), 2)
        .alias("average_vehicle_speed"),

        F.sum(
            F.when(
                F.col("fuel_status") == "Low Fuel",
                1
            ).otherwise(0)
        ).alias("low_fuel_alerts")
    )
)

gps_daily = (
    gps_df
    .groupBy("city", "event_date")
    .agg(
        F.count("*")
        .alias("total_gps_events"),

        F.countDistinct("vehicle_id")
        .alias("unique_tracked_vehicles")
    )
)

traffic_daily = (
    traffic_df
    .groupBy("city", "event_date")
    .agg(
        F.count("*")
        .alias("total_traffic_events"),

        F.round(F.avg("vehicle_count"), 2)
        .alias("average_traffic_volume"),

        F.sum(
            F.when(
                F.col("traffic_status") == "Heavy",
                1
            ).otherwise(0)
        ).alias("heavy_traffic_events")
    )
)

weather_daily = (
    weather_df
    .groupBy("city", "event_date")
    .agg(
        F.count("*")
        .alias("total_weather_events"),

        F.round(F.avg("temperature"), 2)
        .alias("average_temperature"),

        F.round(F.avg("humidity"), 2)
        .alias("average_humidity"),

        F.round(F.avg("wind_speed"), 2)
        .alias("average_wind_speed")
    )
)

emergency_daily = (
    emergency_df
    .groupBy("city", "event_date")
    .agg(
        F.count("*")
        .alias("total_emergency_incidents"),

        F.sum(
            F.when(
                F.col("severity") == "Critical",
                1
            ).otherwise(0)
        ).alias("critical_incidents"),

        F.sum(
            F.when(
                F.col("priority") <= 2,
                1
            ).otherwise(0)
        ).alias("high_priority_alerts")
    )
)


# =====================================================
# 11. Combine Daily Aggregations
# =====================================================

JOIN_KEYS = [
    "city",
    "event_date"
]

city_daily_summary = (
    vehicle_daily

    .join(
        gps_daily,
        JOIN_KEYS,
        "full_outer"
    )

    .join(
        traffic_daily,
        JOIN_KEYS,
        "full_outer"
    )

    .join(
        weather_daily,
        JOIN_KEYS,
        "full_outer"
    )

    .join(
        emergency_daily,
        JOIN_KEYS,
        "full_outer"
    )
)


# Fill missing count values only.
# Missing averages remain null.

count_columns = [
    "total_vehicle_events",
    "unique_vehicles",
    "low_fuel_alerts",
    "total_gps_events",
    "unique_tracked_vehicles",
    "total_traffic_events",
    "heavy_traffic_events",
    "total_weather_events",
    "total_emergency_incidents",
    "critical_incidents",
    "high_priority_alerts"
]

city_daily_summary = city_daily_summary.fillna(
    0,
    subset=count_columns
)

city_daily_summary = city_daily_summary.withColumn(
    "total_city_events",

    F.col("total_vehicle_events")
    + F.col("total_gps_events")
    + F.col("total_traffic_events")
    + F.col("total_weather_events")
    + F.col("total_emergency_incidents")
)

save_gold(
    city_daily_summary,
    "city_daily_summary"
)


# =====================================================
# 12. Release Cached Data
# =====================================================

for df in datasets.values():

    df.unpersist()


# =====================================================
# 13. Finish Pipeline
# =====================================================

print("\n" + "=" * 60)
print("SILVER TO GOLD PIPELINE COMPLETED")
print("Total Gold Analytics Tables: 6")
print("=" * 60)

spark.stop()
