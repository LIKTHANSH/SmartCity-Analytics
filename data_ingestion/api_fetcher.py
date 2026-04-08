"""
Smart City — API Data Fetcher (Fallback Ingestion)
Fetches AQI + Weather from OpenWeatherMap every 5 min.
Generates synthetic traffic data every 30 sec.
Publishes all data to Kafka topics.
"""

import os
import sys
import json
import time
import random
import logging
import threading
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("api_fetcher")

# ── Config ─────────────────────────────────────────────────
API_KEY = os.getenv("OPENWEATHERMAP_API_KEY", "YOUR_API_KEY_HERE")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

ZONES = {
    "anna_nagar":  {"name": "Anna Nagar",  "lat": 13.0850, "lon": 80.2101},
    "t_nagar":     {"name": "T. Nagar",    "lat": 13.0418, "lon": 80.2341},
    "adyar":       {"name": "Adyar",       "lat": 13.0012, "lon": 80.2565},
    "tambaram":    {"name": "Tambaram",     "lat": 12.9249, "lon": 80.1000},
    "ambattur":    {"name": "Ambattur",     "lat": 13.1143, "lon": 80.1548},
}

AQI_URL = "http://api.openweathermap.org/data/2.5/air_pollution?lat={lat}&lon={lon}&appid={key}"
WEATHER_URL = "http://api.openweathermap.org/data/2.5/weather?lat={lat}&lon={lon}&appid={key}"

USE_MOCK = API_KEY == "YOUR_API_KEY_HERE"

# ── Kafka Producer ─────────────────────────────────────────
def create_producer() -> KafkaProducer:
    """Create Kafka producer with retry logic."""
    for attempt in range(5):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS.split(","),
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                acks="all",
                retries=3,
                retry_backoff_ms=500,
            )
            logger.info("Kafka producer connected.")
            return producer
        except KafkaError as e:
            logger.warning("Kafka connection attempt %d failed: %s", attempt + 1, e)
            time.sleep(3)
    logger.error("Could not connect to Kafka after 5 attempts.")
    sys.exit(1)


# ── Mock data generators ──────────────────────────────────
def mock_aqi_data(zone_id: str, zone: dict) -> dict:
    """Generate synthetic AQI data when no API key is available."""
    hour = datetime.now().hour
    base_aqi = 80 + 40 * abs((hour - 8) % 24 - 12) / 12
    return {
        "zone_id": zone_id,
        "aqi": int(base_aqi + random.gauss(0, 20)),
        "co": round(random.uniform(100, 500), 2),
        "no2": round(random.uniform(5, 80), 2),
        "o3": round(random.uniform(10, 120), 2),
        "so2": round(random.uniform(2, 40), 2),
        "pm2_5": round(random.uniform(10, 150), 2),
        "pm10": round(random.uniform(20, 200), 2),
        "nh3": round(random.uniform(1, 30), 2),
        "latitude": zone["lat"],
        "longitude": zone["lon"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def mock_weather_data(zone_id: str, zone: dict) -> dict:
    """Generate synthetic weather data."""
    return {
        "zone_id": zone_id,
        "temp": round(random.uniform(25, 40), 1),
        "humidity": round(random.uniform(40, 95), 1),
        "wind_speed": round(random.uniform(1, 25), 1),
        "wind_deg": random.randint(0, 360),
        "weather_description": random.choice([
            "clear sky", "few clouds", "scattered clouds",
            "broken clouds", "light rain", "haze", "mist"
        ]),
        "latitude": zone["lat"],
        "longitude": zone["lon"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ── API fetchers ──────────────────────────────────────────
def fetch_aqi(zone_id: str, zone: dict) -> dict:
    """Fetch AQI data from OpenWeatherMap or generate mock."""
    if USE_MOCK:
        return mock_aqi_data(zone_id, zone)
    try:
        url = AQI_URL.format(lat=zone["lat"], lon=zone["lon"], key=API_KEY)
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        components = data["list"][0]["components"]
        return {
            "zone_id": zone_id,
            "aqi": data["list"][0]["main"]["aqi"],
            "co": components.get("co"),
            "no2": components.get("no2"),
            "o3": components.get("o3"),
            "so2": components.get("so2"),
            "pm2_5": components.get("pm2_5"),
            "pm10": components.get("pm10"),
            "nh3": components.get("nh3"),
            "latitude": zone["lat"],
            "longitude": zone["lon"],
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error("AQI fetch failed for %s: %s — using mock", zone_id, e)
        return mock_aqi_data(zone_id, zone)


def fetch_weather(zone_id: str, zone: dict) -> dict:
    """Fetch weather data from OpenWeatherMap or generate mock."""
    if USE_MOCK:
        return mock_weather_data(zone_id, zone)
    try:
        url = WEATHER_URL.format(lat=zone["lat"], lon=zone["lon"], key=API_KEY)
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        return {
            "zone_id": zone_id,
            "temp": round(data["main"]["temp"] - 273.15, 1),
            "humidity": data["main"]["humidity"],
            "wind_speed": data["wind"]["speed"],
            "wind_deg": data["wind"].get("deg", 0),
            "weather_description": data["weather"][0]["description"],
            "latitude": zone["lat"],
            "longitude": zone["lon"],
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error("Weather fetch failed for %s: %s — using mock", zone_id, e)
        return mock_weather_data(zone_id, zone)


def generate_traffic(zone_id: str, zone: dict) -> dict:
    """Generate synthetic traffic sensor data."""
    hour = datetime.now().hour
    # Realistic pattern: high traffic 8-10 and 17-19
    if 8 <= hour <= 10 or 17 <= hour <= 19:
        base_count = random.randint(200, 500)
        base_speed = random.uniform(10, 30)
    elif 22 <= hour or hour <= 5:
        base_count = random.randint(10, 60)
        base_speed = random.uniform(50, 80)
    else:
        base_count = random.randint(80, 250)
        base_speed = random.uniform(25, 55)

    congestion = min(10, max(0, int(base_count / 50)))
    return {
        "sensor_id": f"sensor_{zone_id}_{random.randint(1,3)}",
        "zone_id": zone_id,
        "vehicle_count": base_count,
        "avg_speed_kmh": round(base_speed, 1),
        "congestion_level": congestion,
        "latitude": zone["lat"],
        "longitude": zone["lon"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ── Publishing loops ──────────────────────────────────────
def publish_aqi_weather(producer: KafkaProducer):
    """Fetch and publish AQI + weather data every 5 minutes."""
    while True:
        for zone_id, zone in ZONES.items():
            try:
                aqi = fetch_aqi(zone_id, zone)
                producer.send("pollution_topic", value=aqi)
                logger.info("Published AQI for %s: aqi=%s", zone_id, aqi.get("aqi"))

                weather = fetch_weather(zone_id, zone)
                producer.send("weather_topic", value=weather)
                logger.info("Published weather for %s: temp=%s", zone_id, weather.get("temp"))
            except Exception as e:
                logger.error("Publish error for %s: %s", zone_id, e)

        producer.flush()
        logger.info("Sleeping 5 minutes before next AQI/weather fetch...")
        time.sleep(300)


def publish_traffic(producer: KafkaProducer):
    """Generate and publish traffic data every 30 seconds."""
    while True:
        for zone_id, zone in ZONES.items():
            try:
                traffic = generate_traffic(zone_id, zone)
                producer.send("traffic_topic", value=traffic)
                logger.info("Published traffic for %s: vehicles=%d, speed=%.1f",
                            zone_id, traffic["vehicle_count"], traffic["avg_speed_kmh"])
            except Exception as e:
                logger.error("Traffic publish error for %s: %s", zone_id, e)

        producer.flush()
        time.sleep(30)


# ── Main ──────────────────────────────────────────────────
def main():
    logger.info("Starting Smart City Data Fetcher...")
    if USE_MOCK:
        logger.warning("No API key set — using MOCK data for AQI and weather.")

    producer = create_producer()

    aqi_thread = threading.Thread(target=publish_aqi_weather, args=(producer,), daemon=True)
    traffic_thread = threading.Thread(target=publish_traffic, args=(producer,), daemon=True)

    aqi_thread.start()
    traffic_thread.start()

    logger.info("All ingestion threads started. Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        producer.close()


if __name__ == "__main__":
    main()
