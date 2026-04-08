"""
Smart City — PySpark Data Cleaning
Reads from all 3 Kafka topics, validates ranges, drops nulls,
standardizes timestamps to UTC, and writes cleaned data back.
"""

import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, current_timestamp,
    when, lit, expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, TimestampType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("data_cleaning")

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# ── Schemas ────────────────────────────────────────────────
AQI_SCHEMA = StructType([
    StructField("zone_id", StringType()), StructField("aqi", IntegerType()),
    StructField("co", FloatType()), StructField("no2", FloatType()),
    StructField("o3", FloatType()), StructField("so2", FloatType()),
    StructField("pm2_5", FloatType()), StructField("pm10", FloatType()),
    StructField("nh3", FloatType()),
    StructField("latitude", FloatType()), StructField("longitude", FloatType()),
    StructField("timestamp", StringType()),
])

WEATHER_SCHEMA = StructType([
    StructField("zone_id", StringType()), StructField("temp", FloatType()),
    StructField("humidity", FloatType()), StructField("wind_speed", FloatType()),
    StructField("wind_deg", FloatType()),
    StructField("weather_description", StringType()),
    StructField("latitude", FloatType()), StructField("longitude", FloatType()),
    StructField("timestamp", StringType()),
])

TRAFFIC_SCHEMA = StructType([
    StructField("sensor_id", StringType()), StructField("zone_id", StringType()),
    StructField("vehicle_count", IntegerType()),
    StructField("avg_speed_kmh", FloatType()),
    StructField("congestion_level", IntegerType()),
    StructField("latitude", FloatType()), StructField("longitude", FloatType()),
    StructField("timestamp", StringType()),
])


def create_spark():
    """Create SparkSession for structured streaming."""
    return (SparkSession.builder
            .appName("SmartCity_DataCleaning")
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4")
            .config("spark.sql.streaming.checkpointLocation",
                    "C:/smart_city_project/checkpoints/cleaning")
            .getOrCreate())


def read_kafka_stream(spark, topic, schema):
    """Read a Kafka topic and parse JSON."""
    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_SERVERS)
           .option("subscribe", topic)
           .option("startingOffsets", "latest")
           .load())

    return (raw.select(from_json(col("value").cast("string"), schema).alias("data"))
            .select("data.*")
            .withColumn("timestamp", to_timestamp(col("timestamp"))))


def clean_aqi(df):
    """Validate AQI data: AQI 0-500, drop nulls."""
    return (df
            .filter(col("zone_id").isNotNull())
            .filter(col("aqi").isNotNull())
            .filter((col("aqi") >= 0) & (col("aqi") <= 500))
            .filter((col("pm2_5") >= 0) | col("pm2_5").isNull())
            .filter((col("pm10") >= 0) | col("pm10").isNull())
            .withColumn("timestamp",
                        when(col("timestamp").isNull(), current_timestamp())
                        .otherwise(col("timestamp"))))


def clean_weather(df):
    """Validate weather data: temp -10 to 60°C."""
    return (df
            .filter(col("zone_id").isNotNull())
            .filter(col("temp").isNotNull())
            .filter((col("temp") >= -10) & (col("temp") <= 60))
            .filter((col("humidity") >= 0) & (col("humidity") <= 100))
            .withColumn("timestamp",
                        when(col("timestamp").isNull(), current_timestamp())
                        .otherwise(col("timestamp"))))


def clean_traffic(df):
    """Validate traffic data: speed > 0, congestion 0-10."""
    return (df
            .filter(col("zone_id").isNotNull())
            .filter(col("avg_speed_kmh") > 0)
            .filter((col("congestion_level") >= 0) & (col("congestion_level") <= 10))
            .filter(col("vehicle_count") >= 0)
            .withColumn("timestamp",
                        when(col("timestamp").isNull(), current_timestamp())
                        .otherwise(col("timestamp"))))


def write_to_console(df, query_name):
    """Write stream to console for debugging."""
    return (df.writeStream
            .outputMode("append")
            .format("console")
            .queryName(query_name)
            .option("truncate", "false")
            .start())


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Starting data cleaning streams...")

    # Read and clean each topic
    aqi_raw = read_kafka_stream(spark, "pollution_topic", AQI_SCHEMA)
    aqi_clean = clean_aqi(aqi_raw)

    weather_raw = read_kafka_stream(spark, "weather_topic", WEATHER_SCHEMA)
    weather_clean = clean_weather(weather_raw)

    traffic_raw = read_kafka_stream(spark, "traffic_topic", TRAFFIC_SCHEMA)
    traffic_clean = clean_traffic(traffic_raw)

    # Write cleaned streams to console (can be changed to Kafka/DB sink)
    q1 = write_to_console(aqi_clean, "clean_aqi")
    q2 = write_to_console(weather_clean, "clean_weather")
    q3 = write_to_console(traffic_clean, "clean_traffic")

    logger.info("All cleaning streams started. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
