# 🏙️ How to Present: Smart City Air Quality & Traffic System

## 📌 What is this project? (One-line answer)

> "This is a **real-time smart city monitoring system** for Chennai that tracks air pollution, traffic congestion, and weather — and gives intelligent alerts and safe route recommendations."

---

## 🎯 The Problem We Are Solving

Chennai is a growing city with increasing **air pollution** and **traffic congestion**. Currently:
- There is no system that combines AQI + traffic + weather data together
- Fixed pollution alerts (like "AQI > 150 is bad") don't consider local conditions
- People don't know which route is safest to breathe clean air while commuting

**Our system solves all 3 problems.**

---

## 🔧 How the System Works (Simple Flow)

```
Step 1: COLLECT DATA
   ↓ (APIs + Sensors)
Step 2: SEND TO KAFKA (Message Queue)
   ↓ (Real-time streaming)
Step 3: PROCESS & ANALYZE (PySpark + Python)
   ↓ (Clean data, calculate risk, detect spikes)
Step 4: STORE (PostgreSQL + Elasticsearch)
   ↓ (Historical + Real-time storage)
Step 5: SHOW ON DASHBOARD (Flask Web App)
   ↓ (5 interactive pages)
Step 6: SEND ALERTS (If any zone is dangerous)
```

### In even simpler words:
1. We **collect** air quality, weather, and traffic data for 5 areas of Chennai every 5 minutes
2. We **process** this data — calculate risk scores, detect pollution spikes
3. We **show everything** on a beautiful live dashboard with maps
4. We **alert** when any area becomes dangerous
5. We **recommend the safest driving route** avoiding polluted/congested zones

---

## 🏙️ The 5 Chennai Zones We Monitor

| Zone | Area | What happens there |
|------|------|-------------------|
| Anna Nagar | North Chennai | Residential, moderate traffic |
| T. Nagar | Central Chennai | Heavy commercial area, lots of traffic |
| Adyar | South Chennai | Mix of residential and commercial |
| Tambaram | Far South | Suburban, less pollution usually |
| Ambattur | Industrial | Factories, higher pollution risk |

---

## 📊 The 5 Dashboard Pages (What to show your sir)

### Page 1: Live Dashboard
![Live Dashboard showing zone cards with AQI, risk scores, vehicles, speed, and congestion](C:\Users\Likthansh\.gemini\antigravity\brain\45934a65-32b9-4233-a997-3f4bf726ff97\dashboard_main_resnap_1775612520226.png)

**What it shows:** A summary of all 5 zones at a glance:
- **Avg City AQI** (96) — overall air quality of Chennai right now
- **Low Risk Zones** (5) — how many zones are safe
- **Total Vehicles** (590) — total traffic across the city
- Each zone card shows: AQI value, Risk Score, vehicle count, speed, congestion level
- **Color-coded badges**: GREEN (LOW) = safe, YELLOW (MEDIUM) = moderate, RED (CRITICAL) = dangerous
- **Auto-refreshes every 30 seconds** — no need to reload the page

**What to tell sir:** "This page gives a bird's-eye view of the entire city's health in real-time."

---

### Page 2: AQI Heatmap
![Interactive Chennai map with colored AQI circles on each zone](C:\Users\Likthansh\.gemini\antigravity\brain\45934a65-32b9-4233-a997-3f4bf726ff97\heatmap_page_1775612527774.png)

**What it shows:**
- Interactive map of Chennai using **Leaflet.js** (like Google Maps)
- Each zone has a **colored circle** showing air quality:
  - 🟢 Green = Good (0-50)
  - 🟡 Yellow = Moderate (51-100)  
  - 🟠 Orange = Unhealthy (101-150)
  - 🔴 Red = Very Unhealthy (151-300)
- **Click any zone** to see detailed popup: AQI, risk score, vehicles, weather, prediction
- The color legend at the bottom explains what each color means

**What to tell sir:** "This provides geographic visualization. City administrators can quickly see which area has the worst air quality on a map."

---

### Page 3: Traffic Alerts
**What it shows:**
- Table of all zones with congestion level bars
- Zones with congestion 8-10 are highlighted in **RED** (CRITICAL)
- Shows: vehicle count, average speed, congestion out of 10
- Visual progress bars show congestion at a glance

**What to tell sir:** "Traffic managers can identify which roads are most congested and take action like signal changes."

---

### Page 4: Safe Route Recommendation (⭐ NOVELTY 2)
![Route finder with source/destination dropdown and Chennai map](C:\Users\Likthansh\.gemini\antigravity\brain\45934a65-32b9-4233-a997-3f4bf726ff97\route_page_1775612541287.png)

**What it shows:**
- **Select source zone** (e.g., Anna Nagar)
- **Select destination zone** (e.g., Adyar)
- Click **"Find Safest Route"**
- System uses **Dijkstra's algorithm** on a risk-weighted graph to find the safest path
- Shows: recommended route, risk score, which zones to avoid and **why**
- The route is drawn on the map

**What to tell sir:** "This is our unique feature. Instead of just showing shortest route, we show the route with least air pollution and traffic risk. If Ambattur has very bad AQI, the system avoids it."

---

### Page 5: Risk Notifications
![Alert feed showing AQI spike alerts by zone with severity badges](C:\Users\Likthansh\.gemini\antigravity\brain\45934a65-32b9-4233-a997-3f4bf726ff97\alerts_page_1775612547719.png)

**What it shows:**
- Live feed of all triggered alerts
- Each alert shows: which zone, what happened, when, how severe
- Filter by zone or severity (HIGH, MEDIUM, LOW)
- Uses **Adaptive Dynamic Thresholding** (Novelty 1) — not just fixed limits

**What to tell sir:** "This is the alert center. Government officials get real-time notifications when any zone becomes dangerous."

---

## ⭐ The 3 Novelties (Most Important for Review)

### Novelty 1: Adaptive Dynamic Thresholding
**Simple explanation:**
> "Normal systems say AQI > 150 is bad everywhere. But what's normal for an industrial area like Ambattur is different from residential Anna Nagar. Our system **learns what is normal for EACH zone at EACH hour of the day** and alerts only when something is **abnormally bad for that specific area**."

**How it works:**
- We keep 30 days of AQI history per zone
- For each zone + each hour, we calculate: average AQI and standard deviation
- Dynamic threshold = average + (2 × standard deviation)
- This means: "Alert me only if AQI is 2 standard deviations above normal for THIS zone at THIS time"
- Example: If Ambattur normally has AQI 120 at 9 AM, we only alert if it goes above ~160. But Anna Nagar normally has AQI 60 at 9 AM, so we alert if it crosses ~100.

**Technical term:** Rolling Z-score based adaptive thresholds

**File:** `processing/adaptive_thresholding.py`

---

### Novelty 2: Safe Route Recommendation Engine
**Simple explanation:**
> "Like Google Maps, but instead of 'shortest route', we find the **safest route** that avoids polluted and congested zones."

**How it works:**
- Chennai zones are represented as a **graph** (nodes = zones, edges = roads)
- Each road has a **base distance** (in km)
- Every 5 minutes, we calculate a **risk score** for each zone (combining AQI + traffic + weather)
- Road weight = distance × (1 + risk_score/100)
- So roads through dangerous zones become "heavier" (more expensive to travel)
- We use **Dijkstra's shortest path algorithm** to find the route with minimum total risk
- The system also tells you WHY it avoided certain zones

**Technical terms:** NetworkX graph, Dijkstra's algorithm, risk-weighted edges

**Files:** `processing/safe_route_engine.py`, `api/route_api.py`

---

### Novelty 3: LSTM Pollution Prediction
**Simple explanation:**
> "Our system doesn't just show current AQI — it **predicts what AQI will be 30 minutes from now** using deep learning."

**How it works:**
- We collect historical data: AQI, traffic (vehicles, speed), weather (temp, humidity, wind), time of day
- We train an **LSTM neural network** (a type of deep learning model good at time series)
- Input: last 1 hour of data (12 readings × 5 min)
- Output: predicted AQI 30 minutes in the future
- Model has: 2 LSTM layers (64 and 32 neurons) + Dropout (prevents overfitting)
- Retrained every Sunday with new data

**Why LSTM?** Because pollution depends on what happened in the past hour (time series data), and LSTM is designed to remember patterns over time.

**Files:** `ml/pollution_predictor.py` (training), `ml/predict.py` (inference)

---

## 🛠️ Tech Stack (What to mention)

| Layer | Technology | Why |
|-------|-----------|-----|
| Data Ingestion | Apache NiFi + Python | NiFi is visual ETL, Python fallback |
| Message Broker | Apache Kafka | Handles high-speed real-time data streaming |
| Stream Processing | PySpark | Distributed processing for large data |
| Database | PostgreSQL | Reliable, supports complex queries |
| Real-time Search | Elasticsearch | Fast full-text search and aggregations |
| Orchestration | Apache Airflow | Schedule and manage data pipeline jobs |
| ML/AI | TensorFlow LSTM | Time-series prediction |
| Dashboard | Flask + Leaflet.js | Web server + interactive maps |
| Routing | NetworkX | Graph algorithms (Dijkstra) |

---

## 💬 Common Questions Your Sir Might Ask

**Q: "Why did you choose Kafka?"**
> "Because real-time data from multiple sources (AQI API, weather API, traffic sensors) needs to be streamed reliably. Kafka handles this with topics and partitions, ensuring no data is lost."

**Q: "Why Elasticsearch along with PostgreSQL?"**
> "PostgreSQL stores historical data for reports and ML training. Elasticsearch gives us super-fast real-time search and geo-queries for the live dashboard and heatmap."

**Q: "What's the difference between your alert system and a normal one?"**
> "Normal systems use one fixed threshold for everyone (like AQI > 150). Our system uses Adaptive Dynamic Thresholding — it learns what's normal for each zone at each hour, so Ambattur (industrial area) gets different thresholds than Anna Nagar (residential)."

**Q: "How is the safe route different from Google Maps?"**
> "Google Maps optimizes for distance or time. Our system optimizes for HEALTH SAFETY — it avoids zones with high pollution and congestion, even if that route is slightly longer."

**Q: "Is this working with real data?"**
> "Yes, the architecture is designed for OpenWeatherMap API (real AQI data). Currently running with realistic simulated data for demo. Just add an API key to get live data."

**Q: "Can this scale to more zones?"**
> "Yes, just add more zones to the configuration. Kafka handles the load, PySpark distributes processing, and the dashboard auto-adapts."

---

## 🚀 Demo Flow (What to show during review)

1. **Open http://localhost:5000** → Show the Live Dashboard with all 5 zones
2. **Click "AQI Heatmap"** → Show the Chennai map with colored zones
3. **Click any bubble on the map** → Show the popup with detailed stats
4. **Click "Traffic Alerts"** → Show the congestion table with severity colors
5. **Click "Safe Routes"** → Select Anna Nagar → Adyar → Click "Find Safest Route"
6. **Show the route on map** → Explain how it avoids risky zones
7. **Click "Notifications"** → Show the alert feed with adaptive thresholds
8. **Explain the 3 novelties** using the explanations above

**Total demo time: 5-7 minutes**
