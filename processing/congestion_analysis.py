"""
Smart City — Congestion Analysis (PySpark)
Computes congestion score per zone using vehicle_count + avg_speed.
Labels: LOW / MEDIUM / HIGH / CRITICAL
"""

import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, avg, sum as spark_sum,
    when, lit, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("congestion_analysis")

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TRAFFIC_SCHEMA = StructType([
    StructField("sensor_id", StringType()), StructField("zone_id", StringType()),
    StructField("vehicle_count", IntegerType()),
    StructField("avg_speed_kmh", FloatType()),
    StructField("congestion_level", IntegerType()),
    StructField("latitude", FloatType()), StructField("longitude", FloatType()),
    StructField("timestamp", StringType()),
])


def create_spark():
    return (SparkSession.builder
            .appName("SmartCity_CongestionAnalysis")
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4")
            .config("spark.sql.streaming.checkpointLocation",
                    "C:/smart_city_project/checkpoints/congestion")
            .getOrCreate())


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Starting congestion analysis stream...")

    # Read traffic topic
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_SERVERS)
           .option("subscribe", "traffic_topic")
           .option("startingOffsets", "latest")
           .load())

    traffic = (raw.select(from_json(col("value").cast("string"), TRAFFIC_SCHEMA).alias("d"))
               .select("d.*")
               .withColumn("timestamp", to_timestamp(col("timestamp"))))

    # 5-minute sliding window aggregation per zone
    congestion = (traffic
                  .withWatermark("timestamp", "2 minutes")
                  .groupBy(
                      window(col("timestamp"), "5 minutes", "1 minute"),
                      col("zone_id"))
                  .agg(
                      avg("vehicle_count").alias("avg_vehicle_count"),
                      avg("avg_speed_kmh").alias("avg_speed"),
                      avg("congestion_level").alias("avg_congestion"))
                  .withColumn("congestion_score",
                      # Score: high vehicles + low speed = high congestion
                      (col("avg_vehicle_count") / 500.0 * 50 +
                       (1 - col("avg_speed") / 80.0) * 50))
                  .withColumn("congestion_label",
                      when(col("congestion_score") >= 80, lit("CRITICAL"))
                      .when(col("congestion_score") >= 60, lit("HIGH"))
                      .when(col("congestion_score") >= 35, lit("MEDIUM"))
                      .otherwise(lit("LOW"))))

    # Write to console
    query = (congestion.writeStream
             .outputMode("update")
             .format("console")
             .queryName("congestion_analysis")
             .option("truncate", "false")
             .start())

    logger.info("Congestion analysis stream started.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
