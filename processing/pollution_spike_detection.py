"""
Smart City — Pollution Spike Detection (PySpark)
Detects AQI > 150 (unhealthy) using a 10-minute sliding window.
Writes spike alerts to Kafka alert_topic.
"""

import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, avg, max as spark_max,
    when, lit, struct, to_json, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pollution_spike")

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

AQI_SCHEMA = StructType([
    StructField("zone_id", StringType()), StructField("aqi", IntegerType()),
    StructField("co", FloatType()), StructField("no2", FloatType()),
    StructField("o3", FloatType()), StructField("so2", FloatType()),
    StructField("pm2_5", FloatType()), StructField("pm10", FloatType()),
    StructField("nh3", FloatType()),
    StructField("latitude", FloatType()), StructField("longitude", FloatType()),
    StructField("timestamp", StringType()),
])


def create_spark():
    return (SparkSession.builder
            .appName("SmartCity_PollutionSpikeDetection")
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4")
            .config("spark.sql.streaming.checkpointLocation",
                    "C:/smart_city_project/checkpoints/spikes")
            .getOrCreate())


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Starting pollution spike detection...")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_SERVERS)
           .option("subscribe", "pollution_topic")
           .option("startingOffsets", "latest")
           .load())

    aqi_stream = (raw
                  .select(from_json(col("value").cast("string"), AQI_SCHEMA).alias("d"))
                  .select("d.*")
                  .withColumn("timestamp", to_timestamp(col("timestamp"))))

    # 10-minute sliding window to detect sustained spikes
    windowed = (aqi_stream
                .withWatermark("timestamp", "5 minutes")
                .groupBy(
                    window(col("timestamp"), "10 minutes", "2 minutes"),
                    col("zone_id"))
                .agg(
                    avg("aqi").alias("avg_aqi"),
                    spark_max("aqi").alias("max_aqi"),
                    avg("pm2_5").alias("avg_pm25")))

    # Detect spikes: avg AQI > 150 in the window
    spikes = (windowed
              .filter(col("avg_aqi") > 150)
              .withColumn("alert_type", lit("POLLUTION_SPIKE"))
              .withColumn("severity",
                  when(col("avg_aqi") > 300, lit("CRITICAL"))
                  .when(col("avg_aqi") > 200, lit("HIGH"))
                  .otherwise(lit("MEDIUM")))
              .withColumn("message",
                  col("zone_id").cast("string")))

    # Create alert payload for Kafka
    alert_df = (spikes.select(
        to_json(struct(
            col("zone_id"),
            col("alert_type"),
            col("severity"),
            col("avg_aqi"),
            col("max_aqi"),
            col("avg_pm25"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
        )).alias("value")))

    # Write alerts to Kafka alert_topic
    query = (alert_df.writeStream
             .outputMode("update")
             .format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_SERVERS)
             .option("topic", "alert_topic")
             .option("checkpointLocation",
                     "C:/smart_city_project/checkpoints/spike_alerts")
             .start())

    # Also print to console for monitoring
    console_query = (spikes.writeStream
                     .outputMode("update")
                     .format("console")
                     .queryName("pollution_spikes")
                     .option("truncate", "false")
                     .start())

    logger.info("Pollution spike detection started.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
