-- =============================================================
-- Smart City Project — PostgreSQL Schema
-- =============================================================

CREATE TABLE IF NOT EXISTS aqi_readings (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) NOT NULL,
    aqi INTEGER NOT NULL,
    co FLOAT, no2 FLOAT, o3 FLOAT, so2 FLOAT,
    pm2_5 FLOAT, pm10 FLOAT, nh3 FLOAT,
    latitude FLOAT, longitude FLOAT,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE IF NOT EXISTS weather_readings (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) NOT NULL,
    temp FLOAT, humidity FLOAT, wind_speed FLOAT, wind_deg FLOAT,
    weather_description VARCHAR(200),
    latitude FLOAT, longitude FLOAT,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE IF NOT EXISTS traffic_readings (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(50) NOT NULL,
    zone_id VARCHAR(50) NOT NULL,
    vehicle_count INTEGER, avg_speed_kmh FLOAT,
    congestion_level INTEGER CHECK (congestion_level BETWEEN 0 AND 10),
    latitude FLOAT, longitude FLOAT,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE IF NOT EXISTS risk_scores (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) NOT NULL,
    risk_score FLOAT NOT NULL,
    risk_label VARCHAR(20) NOT NULL,
    aqi_component FLOAT, traffic_component FLOAT, weather_component FLOAT,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE IF NOT EXISTS zone_aqi_history (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) NOT NULL,
    hour_of_day INTEGER CHECK (hour_of_day BETWEEN 0 AND 23),
    aqi FLOAT NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE IF NOT EXISTS dynamic_thresholds (
    zone_id VARCHAR(50) NOT NULL,
    hour_of_day INTEGER NOT NULL CHECK (hour_of_day BETWEEN 0 AND 23),
    rolling_mean FLOAT, rolling_std FLOAT, dynamic_threshold FLOAT,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    PRIMARY KEY (zone_id, hour_of_day)
);

CREATE TABLE IF NOT EXISTS aqi_predictions (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) NOT NULL,
    predicted_aqi FLOAT NOT NULL,
    confidence_low FLOAT, confidence_high FLOAT,
    prediction_for_timestamp TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS route_graph_state (
    id SERIAL PRIMARY KEY,
    graph_json TEXT NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alerts (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) NOT NULL,
    alert_type VARCHAR(50) NOT NULL,
    message TEXT, severity VARCHAR(20) NOT NULL,
    triggered_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_aqi_zone_ts ON aqi_readings(zone_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_weather_zone_ts ON weather_readings(zone_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_traffic_zone_ts ON traffic_readings(zone_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_risk_zone_ts ON risk_scores(zone_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_alerts_zone_ts ON alerts(zone_id, triggered_at);
CREATE INDEX IF NOT EXISTS idx_zone_aqi_hist ON zone_aqi_history(zone_id, hour_of_day, timestamp);
CREATE INDEX IF NOT EXISTS idx_predictions_zone ON aqi_predictions(zone_id, prediction_for_timestamp);
