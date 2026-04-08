# Smart City Real-Time Air Quality & Traffic Analytics System

## Overview

Build a complete real-time smart city data pipeline for Chennai, India that ingests AQI, weather, and traffic data, processes it through streaming + batch architecture, stores it, orchestrates workflows, and serves live dashboards with intelligent alerts.

## System Context (Discovered)

| Component | Status | Path |
|-----------|--------|------|
| Apache NiFi 2.7.2 | ✅ Installed | `C:\nifi-2.7.2` |
| Kafka 2.13-4.2.0 | 📦 Zip at Downloads | `C:\Users\Likthansh\Downloads\kafka_2.13-4.2.0.tgz` |
| Elasticsearch 9.3.0 | ✅ Installed | `C:\ELK\elasticsearch` |
| Kibana 9.3.0 | ✅ Installed | `C:\ELK\kibana` |
| Python 3.10.11 | ✅ Installed | System |
| Docker | ❌ NOT installed | N/A |

> [!IMPORTANT]
> **Docker is NOT installed on this machine.** The user requested Docker for Airflow and PostgreSQL, but Docker/Docker Desktop is not available. I will adapt:
> - **PostgreSQL**: Install natively via pip (`psycopg2`) and provide a download/setup script, OR use SQLite as a fallback. **Recommend: User installs PostgreSQL natively or I provide a portable PostgreSQL setup script.**
> - **Airflow**: Install via pip in a virtual environment (Airflow supports standalone mode on Windows with constraints).
> - The `docker-compose.yml` will still be generated for reference but a `setup_services.bat` script will be the primary way to start services.

## User Review Required

> [!WARNING]
> **Docker Not Available**: Docker Desktop is not installed. I'll proceed with:
> 1. **PostgreSQL** — Install via native Windows installer script or use the portable version. The `init_db.sql` will work with any PostgreSQL instance.
> 2. **Airflow** — Install in the Python venv via pip (standalone mode). Note: Apache Airflow on Windows has limitations; I'll use the `standalone` command.
> 3. A `docker-compose.yml` will still be generated for completeness, but a native `setup_all.bat` script will be the primary startup method.

> [!IMPORTANT]
> **API Key Required**: The OpenWeatherMap API key is needed for AQI and Weather data fetching. I'll put a placeholder `YOUR_API_KEY_HERE` in `.env`. You'll need a free API key from https://openweathermap.org/api.

## Proposed Changes

The project will be built at `C:\smart_city_project\` with 40+ files across 10 directories.

### Phase 0 — Environment Setup

1. Extract Kafka `.tgz` to `C:\kafka`
2. Create Python venv at `C:\smart_city_project\venv`
3. Install all pip dependencies

---

### Phase 1 — Core Configuration Files

#### [NEW] docker-compose.yml
- PostgreSQL and Airflow containers (reference; non-functional without Docker)
- Native setup instructions embedded as comments

#### [NEW] requirements.txt
- All Python dependencies: pyspark, kafka-python, flask, psycopg2-binary, sqlalchemy, elasticsearch, folium, networkx, tensorflow/keras, pandas, numpy, etc.

#### [NEW] .env
- API keys, DB credentials, Kafka broker, Elasticsearch host, all config

#### [NEW] setup_all.bat
- Master startup script for Windows that starts Kafka, creates topics, initializes DB, and launches services

---

### Phase 2 — Storage Layer (storage/)

#### [NEW] storage/init_db.sql
- 9 PostgreSQL tables: aqi_readings, weather_readings, traffic_readings, risk_scores, zone_aqi_history, dynamic_thresholds, aqi_predictions, route_graph_state, alerts

#### [NEW] storage/db_connector.py
- SQLAlchemy connection pooling, session management, helper functions for CRUD operations

#### [NEW] storage/elasticsearch_setup.py
- Creates 5 indices with proper mappings (geo_point for coordinates): aqi_realtime, traffic_realtime, risk_scores_realtime, predictions, alerts

---

### Phase 3 — Kafka Setup (kafka/)

#### [NEW] kafka/create_topics.bat
- Windows batch script (not .sh) to create topics: pollution_topic, weather_topic, traffic_topic, alert_topic (3 partitions each)

---

### Phase 4 — Data Ingestion (data_ingestion/)

#### [NEW] data_ingestion/api_fetcher.py
- Fetches AQI + weather from OpenWeatherMap for 5 Chennai zones every 5 min
- Generates synthetic traffic sensor data every 30 sec
- Publishes to Kafka topics with error handling and reconnection

#### [NEW] data_ingestion/traffic_simulator.py
- Generates realistic traffic CSV data with time-of-day patterns
- Writes to `C:\nifi_input` for NiFi pickup and/or directly to Kafka

#### [NEW] data_ingestion/nifi_flow_template.json
- NiFi flow template with InvokeHTTP, GetFile, EvaluateJsonPath, PublishKafka processors

---

### Phase 5 — Processing Layer (processing/)

#### [NEW] processing/data_cleaning.py
- PySpark Structured Streaming from 3 Kafka topics
- Drop nulls, validate ranges, standardize timestamps to UTC

#### [NEW] processing/congestion_analysis.py
- PySpark job computing congestion scores per zone
- Labels: LOW/MEDIUM/HIGH/CRITICAL

#### [NEW] processing/pollution_spike_detection.py
- Sliding 10-min window spike detection (AQI > 150)
- Writes alerts to alert_topic

#### [NEW] processing/risk_score_calculation.py
- Composite risk = 0.5*AQI + 0.3*congestion + 0.2*weather_risk
- Outputs to PostgreSQL and Elasticsearch

#### [NEW] processing/adaptive_thresholding.py — NOVELTY 1
- Rolling Z-score dynamic thresholds per zone per hour-of-day
- PySpark Window functions over 30-day rolling window
- Writes to dynamic_thresholds table

#### [NEW] processing/safe_route_engine.py — NOVELTY 2
- NetworkX weighted graph of Chennai zones
- Dijkstra shortest path with risk-weighted edges
- Updates graph state in PostgreSQL

---

### Phase 6 — ML Layer (ml/)

#### [NEW] ml/pollution_predictor.py — NOVELTY 3
- LSTM model: 2 layers (64, 32 units) + Dropout + Dense
- Features: AQI, traffic, weather, temporal
- Trains on 90 days of historical data

#### [NEW] ml/predict.py
- Inference script loading saved model
- Outputs predicted AQI 30min ahead with confidence intervals

---

### Phase 7 — Orchestration (airflow/)

#### [NEW] airflow/dags/smart_city_dag.py
- 6 DAGs: data_ingestion, processing, route_weight_updater, ml_prediction, model_retrain, report_generation
- Proper scheduling and task dependencies

---

### Phase 8 — API Layer (api/)

#### [NEW] api/route_api.py
- Flask REST API on port 5001
- POST /recommend-route — Dijkstra safe route
- GET /zone-risk — current risk per zone

---

### Phase 9 — Dashboard (dashboard/)

#### [NEW] dashboard/app.py
- Flask app on port 5000 with 5 pages
- Auto-refresh AJAX, Bootstrap 5, modern aesthetics

#### [NEW] dashboard/templates/base.html
- Premium dark theme base template with sidebar navigation

#### [NEW] dashboard/templates/dashboard.html
- Live AQI cards, risk scores, congestion per zone

#### [NEW] dashboard/templates/heatmap.html
- Folium/Leaflet.js Chennai map with AQI overlay

#### [NEW] dashboard/templates/traffic.html
- Traffic alerts table with CRITICAL highlighting

#### [NEW] dashboard/templates/route.html
- Safe route recommendation UI with map visualization

#### [NEW] dashboard/templates/alerts.html
- Live alert feed with filters

---

### Phase 10 — Documentation

#### [NEW] README.md
- Project overview, ASCII architecture diagram, setup steps, component-by-component run instructions, novelty testing guide

## Open Questions

> [!IMPORTANT]
> 1. **PostgreSQL**: Since Docker is not available, should I:
>    - **(A)** Write the code to work with PostgreSQL and assume you'll install it natively (I'll provide the download link and setup script)?
>    - **(B)** Use SQLite as a lightweight alternative that requires no installation?
>    - **Recommendation**: Option A — the code will target PostgreSQL but will work once you install it. I'll provide a setup script.
>
> 2. **Airflow**: Since Docker is not available, should I:
>    - **(A)** Install Airflow via pip in the venv (works on Windows with `airflow standalone`)?
>    - **(B)** Skip Airflow and use a simpler Python scheduler (APScheduler) that achieves the same DAG-like scheduling?
>    - **Recommendation**: Option A for full compliance, but Option B is more reliable on Windows.
>
> 3. **OpenWeatherMap API Key**: Do you have one, or should I code the system to work with synthetic/mock data when no API key is provided?
>
> 4. **PySpark**: Is Apache Spark installed on this machine? If not, I'll include installation in the setup script or fall back to pandas-based processing.

## Verification Plan

### Automated Tests
1. Run `python data_ingestion/api_fetcher.py` — verify Kafka messages produced
2. Run `python storage/elasticsearch_setup.py` — verify indices created
3. Run `python api/route_api.py` — test endpoints with curl
4. Run `python dashboard/app.py` — verify pages load at localhost:5000
5. Run `python ml/predict.py` — verify prediction output

### Manual Verification
- Start Kafka, verify topics with `kafka-topics.bat --list`
- Open dashboard at http://localhost:5000, verify all 5 pages render
- Test `/recommend-route` API with sample request
- Verify Elasticsearch indices at http://localhost:9200/_cat/indices

## Execution Order

1. Extract Kafka → Create venv → Install dependencies
2. `docker-compose.yml` + `requirements.txt` + `.env`
3. `storage/init_db.sql` → `storage/db_connector.py` → `storage/elasticsearch_setup.py`
4. `kafka/create_topics.bat`
5. `data_ingestion/api_fetcher.py` → `data_ingestion/traffic_simulator.py` → `data_ingestion/nifi_flow_template.json`
6. All `processing/*.py` files (6 files)
7. `ml/pollution_predictor.py` → `ml/predict.py`
8. `airflow/dags/smart_city_dag.py`
9. `api/route_api.py`
10. `dashboard/app.py` + all templates (6 files)
11. `README.md` + `setup_all.bat`
