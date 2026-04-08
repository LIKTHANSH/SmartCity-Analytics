# 🏙️ Smart City Real-Time Air Quality & Traffic Analytics System

## Chennai, India — 5-Zone Monitoring

A real-time smart city data pipeline that ingests AQI, weather, and traffic data, processes it through a streaming + batch architecture, stores it in PostgreSQL and Elasticsearch, orchestrates workflows, and serves live dashboards with intelligent alerts.

---

## 🏗️ Architecture

```
┌──────────────┐   ┌──────────────┐   ┌──────────────────┐
│  OpenWeather  │   │   Traffic    │   │    Apache NiFi   │
│   AQI API     │   │  Simulator   │   │   (Visual ETL)   │
└──────┬───────┘   └──────┬───────┘   └────────┬─────────┘
       │                  │                     │
       ▼                  ▼                     ▼
┌─────────────────────────────────────────────────────────┐
│                    Apache Kafka                          │
│  pollution_topic │ weather_topic │ traffic_topic         │
└──────────┬──────────────┬──────────────┬────────────────┘
           │              │              │
           ▼              ▼              ▼
┌─────────────────────────────────────────────────────────┐
│              PySpark Structured Streaming                │
│  ┌─────────┐ ┌────────────┐ ┌──────────┐ ┌──────────┐  │
│  │Cleaning │ │ Congestion │ │  Spike   │ │   Risk   │  │
│  │Pipeline │ │ Analysis   │ │Detection │ │  Scores  │  │
│  └─────────┘ └────────────┘ └──────────┘ └──────────┘  │
└──────────┬──────────────────────────────┬───────────────┘
           │                              │
    ┌──────▼───────┐              ┌───────▼──────┐
    │  PostgreSQL   │              │Elasticsearch │
    │  (Historical) │              │  (Real-time) │
    └──────┬───────┘              └───────┬──────┘
           │                              │
           ▼                              ▼
┌─────────────────────────────────────────────────────────┐
│              Flask Dashboard (Port 5000)                 │
│  Live Dashboard │ Heatmap │ Traffic │ Routes │ Alerts   │
└─────────────────────────────────────────────────────────┘
```

---

## 🌟 Three Novelties

### Novelty 1: Adaptive Dynamic Thresholding
Instead of fixed AQI > 150 alerts, uses **rolling Z-score** per zone per hour-of-day.
- 30-day rolling window of AQI readings
- `dynamic_threshold = rolling_mean + 2 × rolling_std`
- Location-aware and time-aware alerts
- File: `processing/adaptive_thresholding.py`

### Novelty 2: Safe Route Recommendation Engine
Risk-weighted Dijkstra routing between Chennai zones.
- NetworkX graph with 5 zones as nodes
- Edge weights: `distance × (1 + risk_score/100)`
- REST API: `POST /recommend-route`
- Avoided zones with reasons
- Files: `processing/safe_route_engine.py`, `api/route_api.py`

### Novelty 3: LSTM Pollution Prediction
Predicts AQI 30 minutes ahead using traffic + weather patterns.
- 2-layer LSTM (64, 32 units) with Dropout
- 12-step lookback (1 hour of 5-min readings)
- Features: AQI, traffic, weather, temporal
- Files: `ml/pollution_predictor.py`, `ml/predict.py`

---

## 📁 Project Structure

```
SmartCity/
├── docker-compose.yml          # PostgreSQL + Airflow (Docker)
├── requirements.txt            # Python dependencies
├── .env                        # Environment variables
├── setup_all.bat               # Windows master setup script
├── data_ingestion/
│   ├── api_fetcher.py          # API ingestion + Kafka publisher
│   ├── traffic_simulator.py    # Synthetic traffic CSV generator
│   └── nifi_flow_template.json # NiFi importable flow
├── kafka/
│   └── create_topics.bat       # Topic creation script
├── processing/
│   ├── data_cleaning.py        # PySpark data validation
│   ├── congestion_analysis.py  # Windowed congestion scoring
│   ├── pollution_spike_detection.py  # 10-min spike detection
│   ├── risk_score_calculation.py     # Composite risk scores
│   ├── adaptive_thresholding.py      # ★ NOVELTY 1
│   └── safe_route_engine.py         # ★ NOVELTY 2
├── ml/
│   ├── pollution_predictor.py  # ★ NOVELTY 3 (training)
│   ├── predict.py              # LSTM inference
│   └── models/                 # Saved models
├── storage/
│   ├── init_db.sql             # PostgreSQL schema (9 tables)
│   ├── db_connector.py         # SQLAlchemy ORM + helpers
│   └── elasticsearch_setup.py  # ES index creation
├── airflow/
│   └── dags/
│       └── smart_city_dag.py   # 6 DAGs
├── api/
│   └── route_api.py            # Route recommendation API
└── dashboard/
    ├── app.py                  # Flask dashboard
    └── templates/
        ├── base.html           # Dark glassmorphism layout
        ├── dashboard.html      # Live zone cards
        ├── heatmap.html        # Leaflet AQI map
        ├── traffic.html        # Traffic alerts table
        ├── route.html          # Safe route finder
        └── alerts.html         # Alert notifications
```

---

## 🚀 Quick Start

### Prerequisites
- Windows 11
- Python 3.10+
- Apache Kafka (extracted to `C:\kafka`)
- Elasticsearch (at `C:\ELK`)
- Apache NiFi (at `C:\nifi-2.7.2`)

### 1. Setup
```batch
REM Run the master setup script
setup_all.bat
```

### 2. Start the Dashboard
```batch
cd d:\Projects\SmartCity
C:\smart_city_project\venv\Scripts\activate
python dashboard\app.py
```
Open http://localhost:5000

### 3. Start Data Ingestion
```batch
python data_ingestion\api_fetcher.py
```

### 4. Start Route API
```batch
python api\route_api.py
```
Test: `curl -X POST http://localhost:5001/recommend-route -H "Content-Type: application/json" -d "{\"source_zone\":\"Anna Nagar\",\"destination_zone\":\"Adyar\"}"`

### 5. Train LSTM Model
```batch
python ml\pollution_predictor.py
```

### 6. Run PySpark Jobs (requires Spark)
```batch
spark-submit processing\data_cleaning.py
spark-submit processing\congestion_analysis.py
```

---

## 🔑 Configuration

Edit `.env` to configure:
- `OPENWEATHERMAP_API_KEY` — Get free key from openweathermap.org
- `POSTGRES_*` — PostgreSQL connection
- `ELASTICSEARCH_*` — Elasticsearch connection
- `KAFKA_BOOTSTRAP_SERVERS` — Kafka broker address

---

## 🏙️ Monitored Zones

| Zone | Latitude | Longitude |
|------|----------|-----------|
| Anna Nagar | 13.0850 | 80.2101 |
| T. Nagar | 13.0418 | 80.2341 |
| Adyar | 13.0012 | 80.2565 |
| Tambaram | 12.9249 | 80.1000 |
| Ambattur | 13.1143 | 80.1548 |

---

## 📡 API Endpoints

### Dashboard (Port 5000)
| Endpoint | Method | Description |
|----------|--------|-------------|
| `/dashboard` | GET | Live monitoring dashboard |
| `/heatmap` | GET | Interactive AQI map |
| `/traffic` | GET | Traffic alerts |
| `/route` | GET | Safe route finder UI |
| `/alerts` | GET | Alert notifications |
| `/api/live-data` | GET | JSON live data |
| `/api/alerts` | GET | Alert feed (filterable) |
| `/api/predictions` | GET | LSTM predictions |

### Route API (Port 5001)
| Endpoint | Method | Description |
|----------|--------|-------------|
| `/recommend-route` | POST | Dijkstra safe route |
| `/zone-risk` | GET | All zone risk scores |
| `/health` | GET | Health check |
