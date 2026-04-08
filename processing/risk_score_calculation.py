"""
Smart City — Composite Risk Score Calculation (PySpark)
risk_score = 0.5 * normalized_AQI + 0.3 * congestion_score + 0.2 * weather_risk
Weather risk: humidity > 80% or wind < 5 kmh (traps pollutants)
"""

import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, avg,
    when, lit, greatest, least, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("risk_score")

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
    return (SparkSession.builder
            .appName("SmartCity_RiskScore")
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4")
            .config("spark.sql.streaming.checkpointLocation",
                    "C:/smart_city_project/checkpoints/risk")
            .getOrCreate())


def read_stream(spark, topic, schema):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_SERVERS)
           .option("subscribe", topic)
           .option("startingOffsets", "latest")
           .load())
    return (raw.select(from_json(col("value").cast("string"), schema).alias("d"))
            .select("d.*")
            .withColumn("timestamp", to_timestamp(col("timestamp"))))


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Starting risk score calculation...")

    # Read all 3 streams
    aqi = read_stream(spark, "pollution_topic", AQI_SCHEMA)
    weather = read_stream(spark, "weather_topic", WEATHER_SCHEMA)
    traffic = read_stream(spark, "traffic_topic", TRAFFIC_SCHEMA)

    # Aggregate AQI by zone (5-min window)
    aqi_agg = (aqi.withWatermark("timestamp", "5 minutes")
               .groupBy(window("timestamp", "5 minutes"), "zone_id")
               .agg(avg("aqi").alias("avg_aqi")))

    # Aggregate traffic by zone
    traffic_agg = (traffic.withWatermark("timestamp", "5 minutes")
                   .groupBy(window("timestamp", "5 minutes"), "zone_id")
                   .agg(avg("vehicle_count").alias("avg_vehicles"),
                        avg("avg_speed_kmh").alias("avg_speed"),
                        avg("congestion_level").alias("avg_congestion")))

    # Aggregate weather by zone
    weather_agg = (weather.withWatermark("timestamp", "5 minutes")
                   .groupBy(window("timestamp", "5 minutes"), "zone_id")
                   .agg(avg("humidity").alias("avg_humidity"),
                        avg("wind_speed").alias("avg_wind")))

    # For streaming join, write each to memory table and query
    aqi_agg.writeStream.outputMode("update").format("memory").queryName("aqi_agg").start()
    traffic_agg.writeStream.outputMode("update").format("memory").queryName("traffic_agg").start()
    weather_agg.writeStream.outputMode("update").format("memory").queryName("weather_agg").start()

    import time
    time.sleep(10)  # Wait for initial data

    # Periodically compute risk scores from memory tables
    while True:
        try:
            aqi_df = spark.sql("SELECT * FROM aqi_agg")
            traffic_df = spark.sql("SELECT * FROM traffic_agg")
            weather_df = spark.sql("SELECT * FROM weather_agg")

            if aqi_df.count() > 0:
                # Join on zone_id
                joined = (aqi_df.alias("a")
                          .join(traffic_df.alias("t"),
                                (col("a.zone_id") == col("t.zone_id")), "left")
                          .join(weather_df.alias("w"),
                                (col("a.zone_id") == col("w.zone_id")), "left")
                          .select(
                              col("a.zone_id"),
                              col("a.avg_aqi"),
                              col("t.avg_congestion"),
                              col("t.avg_vehicles"),
                              col("t.avg_speed"),
                              col("w.avg_humidity"),
                              col("w.avg_wind")))

                # Compute risk score
                risk_df = (joined
                    .withColumn("normalized_aqi",
                        least(lit(100.0), col("avg_aqi") / 5.0))
                    .withColumn("congestion_score",
                        when(col("avg_congestion").isNull(), lit(0))
                        .otherwise(col("avg_congestion") * 10.0))
                    .withColumn("weather_risk",
                        when((col("avg_humidity") > 80) | (col("avg_wind") < 5),
                             lit(80.0))
                        .otherwise(lit(20.0)))
                    .withColumn("risk_score",
                        (col("normalized_aqi") * 0.5 +
                         col("congestion_score") * 0.3 +
                         col("weather_risk") * 0.2))
                    .withColumn("risk_score",
                        least(lit(100.0), greatest(lit(0.0), col("risk_score"))))
                    .withColumn("risk_label",
                        when(col("risk_score") >= 75, lit("CRITICAL"))
                        .when(col("risk_score") >= 50, lit("HIGH"))
                        .when(col("risk_score") >= 25, lit("MEDIUM"))
                        .otherwise(lit("LOW"))))

                risk_df.select("zone_id", "risk_score", "risk_label",
                               "normalized_aqi", "congestion_score",
                               "weather_risk").show(truncate=False)

        except Exception as e:
            logger.warning("Risk computation cycle: %s", e)

        time.sleep(60)


if __name__ == "__main__":
    main()
