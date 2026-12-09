
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# 1. Create Spark Session

spark = SparkSession.builder \
    .appName("SmartCityStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# 2. Kafka Configuration

KAFKA_SERVER = "localhost:9092"

TOPICS = (
    "vehicle_data,"
    "gps_data,"
    "traffic_data,"
    "weather_data,"
    "emergency_data"
)


# 3. Read Real-Time Data from Kafka

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVER) \
    .option("subscribe", TOPICS) \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", 1000) \
    .load()


# 4. Convert Binary Data into String

streaming_df = kafka_df.select(
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    col("key").cast("string").alias("message_key"),
    col("value").cast("string").alias("json_data")
)


# 5. Display Streaming Data

query = streaming_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("numRows", 10) \
    .trigger(processingTime="5 seconds") \
    .start()


# 6. Keep Streaming Active

query.awaitTermination()
