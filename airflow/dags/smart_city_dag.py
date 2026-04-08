"""
Smart City — Airflow DAGs for Smart City Pipeline
6 DAGs: ingestion, processing, route update, prediction, retrain, reporting
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Project root for imports
PROJECT_ROOT = os.getenv("PROJECT_ROOT", "/opt/airflow/project")
sys.path.insert(0, PROJECT_ROOT)

# ── Default args ───────────────────────────────────────────
default_args = {
    "owner": "smart_city",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "start_date": datetime(2025, 1, 1),
}


# ═══════════════════════════════════════════════════════════
# DAG 1: Data Ingestion (every 5 minutes)
# ═══════════════════════════════════════════════════════════
def _fetch_aqi():
    from data_ingestion.api_fetcher import fetch_aqi, ZONES
    from storage.db_connector import get_session, insert_aqi_reading
    for zone_id, zone in ZONES.items():
        data = fetch_aqi(zone_id, zone)
        with get_session() as session:
            insert_aqi_reading(session, zone_id, data)


def _fetch_weather():
    from data_ingestion.api_fetcher import fetch_weather, ZONES
    from storage.db_connector import get_session, insert_weather_reading
    for zone_id, zone in ZONES.items():
        data = fetch_weather(zone_id, zone)
        with get_session() as session:
            insert_weather_reading(session, zone_id, data)


def _generate_traffic():
    from data_ingestion.api_fetcher import generate_traffic, ZONES
    from storage.db_connector import get_session, insert_traffic_reading
    for zone_id, zone in ZONES.items():
        data = generate_traffic(zone_id, zone)
        with get_session() as session:
            insert_traffic_reading(session, data)


with DAG("data_ingestion_dag",
         default_args=default_args,
         schedule_interval="*/5 * * * *",
         catchup=False,
         tags=["ingestion"]) as dag1:

    fetch_aqi_task = PythonOperator(task_id="fetch_aqi", python_callable=_fetch_aqi)
    fetch_weather_task = PythonOperator(task_id="fetch_weather", python_callable=_fetch_weather)
    generate_traffic_task = PythonOperator(task_id="generate_traffic", python_callable=_generate_traffic)

    fetch_aqi_task >> fetch_weather_task >> generate_traffic_task


# ═══════════════════════════════════════════════════════════
# DAG 2: Processing (every 5 minutes)
# ═══════════════════════════════════════════════════════════
def _compute_risk_scores():
    import pandas as pd
    from storage.db_connector import get_session, get_latest_aqi, get_latest_traffic, insert_risk_score
    from storage.db_connector import engine
    from sqlalchemy import text

    with get_session() as session:
        aqi_data = get_latest_aqi(session)
        traffic_data = get_latest_traffic(session)

    aqi_map = {r["zone_id"]: r for r in aqi_data}
    traffic_map = {r["zone_id"]: r for r in traffic_data}

    for zone_id in ["anna_nagar", "t_nagar", "adyar", "tambaram", "ambattur"]:
        aqi_val = aqi_map.get(zone_id, {}).get("aqi", 50)
        congestion = traffic_map.get(zone_id, {}).get("congestion_level", 3)

        norm_aqi = min(100, aqi_val / 5.0)
        cong_score = congestion * 10
        weather_risk = 40  # Default moderate

        risk_score = 0.5 * norm_aqi + 0.3 * cong_score + 0.2 * weather_risk
        risk_score = min(100, max(0, risk_score))

        if risk_score >= 75:
            label = "CRITICAL"
        elif risk_score >= 50:
            label = "HIGH"
        elif risk_score >= 25:
            label = "MEDIUM"
        else:
            label = "LOW"

        with get_session() as session:
            insert_risk_score(session, zone_id, {
                "risk_score": round(risk_score, 2),
                "risk_label": label,
                "aqi_component": round(norm_aqi, 2),
                "traffic_component": round(cong_score, 2),
                "weather_component": round(weather_risk, 2),
            })


def _detect_spikes():
    from processing.adaptive_thresholding import run_adaptive_check
    from storage.db_connector import get_session, get_latest_aqi
    with get_session() as session:
        aqi_data = get_latest_aqi(session)
    run_adaptive_check(aqi_data)


def _update_dynamic_thresholds():
    from processing.adaptive_thresholding import compute_dynamic_thresholds
    compute_dynamic_thresholds()


def _index_to_elasticsearch():
    from storage.elasticsearch_setup import (
        index_aqi_reading, index_traffic_reading, index_risk_score
    )
    from storage.db_connector import get_session, get_latest_aqi, get_latest_traffic, get_latest_risk_scores
    from storage.db_connector import ZONES

    with get_session() as session:
        for aqi in get_latest_aqi(session):
            zone = ZONES.get(aqi["zone_id"], {})
            aqi["latitude"] = zone.get("lat")
            aqi["longitude"] = zone.get("lon")
            index_aqi_reading(aqi["zone_id"], aqi)

        for traffic in get_latest_traffic(session):
            zone = ZONES.get(traffic["zone_id"], {})
            traffic["latitude"] = zone.get("lat")
            traffic["longitude"] = zone.get("lon")
            index_traffic_reading(traffic)

        for risk in get_latest_risk_scores(session):
            zone = ZONES.get(risk["zone_id"], {})
            risk["latitude"] = zone.get("lat")
            risk["longitude"] = zone.get("lon")
            index_risk_score(risk["zone_id"], risk)


with DAG("processing_dag",
         default_args=default_args,
         schedule_interval="*/5 * * * *",
         catchup=False,
         tags=["processing"]) as dag2:

    risk_task = PythonOperator(task_id="compute_risk_scores", python_callable=_compute_risk_scores)
    spike_task = PythonOperator(task_id="detect_spikes", python_callable=_detect_spikes)
    threshold_task = PythonOperator(task_id="update_dynamic_thresholds",
                                    python_callable=_update_dynamic_thresholds)
    es_task = PythonOperator(task_id="index_to_elasticsearch", python_callable=_index_to_elasticsearch)

    risk_task >> spike_task >> threshold_task >> es_task


# ═══════════════════════════════════════════════════════════
# DAG 3: Route Weight Updater (every 5 minutes)
# ═══════════════════════════════════════════════════════════
def _update_route_graph():
    from processing.safe_route_engine import update_graph_from_db
    update_graph_from_db()


with DAG("route_weight_updater_dag",
         default_args=default_args,
         schedule_interval="*/5 * * * *",
         catchup=False,
         tags=["routing"]) as dag3:

    update_graph = PythonOperator(task_id="update_graph_weights",
                                   python_callable=_update_route_graph)


# ═══════════════════════════════════════════════════════════
# DAG 4: ML Prediction (every 5 minutes)
# ═══════════════════════════════════════════════════════════
def _run_predictions():
    from ml.predict import predict_all_zones
    predict_all_zones()


with DAG("ml_prediction_dag",
         default_args=default_args,
         schedule_interval="*/5 * * * *",
         catchup=False,
         tags=["ml"]) as dag4:

    predict = PythonOperator(task_id="run_lstm_inference", python_callable=_run_predictions)


# ═══════════════════════════════════════════════════════════
# DAG 5: Model Retrain (every Sunday 2 AM)
# ═══════════════════════════════════════════════════════════
def _retrain_model():
    from ml.pollution_predictor import train
    train()


with DAG("model_retrain_dag",
         default_args=default_args,
         schedule_interval="0 2 * * 0",
         catchup=False,
         tags=["ml", "retrain"]) as dag5:

    retrain = PythonOperator(task_id="retrain_lstm", python_callable=_retrain_model)


# ═══════════════════════════════════════════════════════════
# DAG 6: Report Generation (daily 6 AM)
# ═══════════════════════════════════════════════════════════
def _generate_daily_report():
    import logging
    from datetime import datetime, timedelta, timezone
    from storage.db_connector import get_session, engine
    from sqlalchemy import text
    from fpdf import FPDF

    logger = logging.getLogger("report")
    report_dir = os.path.join(PROJECT_ROOT, "reports")
    os.makedirs(report_dir, exist_ok=True)

    yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).date()

    with engine.connect() as conn:
        # Daily aggregates
        aqi_agg = conn.execute(text("""
            SELECT zone_id, AVG(aqi) as avg_aqi, MAX(aqi) as max_aqi, MIN(aqi) as min_aqi
            FROM aqi_readings
            WHERE timestamp::date = :dt
            GROUP BY zone_id
        """), {"dt": str(yesterday)}).fetchall()

        # Critical alerts count
        alerts = conn.execute(text("""
            SELECT zone_id, COUNT(*) as alert_count
            FROM alerts
            WHERE triggered_at::date = :dt AND severity IN ('CRITICAL', 'HIGH')
            GROUP BY zone_id
        """), {"dt": str(yesterday)}).fetchall()

    # Generate PDF
    pdf = FPDF()
    pdf.add_page()
    pdf.set_font("Helvetica", "B", 16)
    pdf.cell(0, 10, f"Smart City Daily Report — {yesterday}", ln=True, align="C")
    pdf.ln(10)

    pdf.set_font("Helvetica", "B", 12)
    pdf.cell(0, 8, "AQI Summary by Zone", ln=True)
    pdf.set_font("Helvetica", "", 10)

    for row in aqi_agg:
        pdf.cell(0, 6,
                 f"  {row[0]}: Avg={row[1]:.0f}, Max={row[2]}, Min={row[3]}",
                 ln=True)

    pdf.ln(5)
    pdf.set_font("Helvetica", "B", 12)
    pdf.cell(0, 8, "Critical/High Alerts", ln=True)
    pdf.set_font("Helvetica", "", 10)

    if alerts:
        for row in alerts:
            pdf.cell(0, 6, f"  {row[0]}: {row[1]} alerts", ln=True)
    else:
        pdf.cell(0, 6, "  No critical alerts.", ln=True)

    report_path = os.path.join(report_dir, f"report_{yesterday}.pdf")
    pdf.output(report_path)
    logger.info("Daily report saved to %s", report_path)


with DAG("report_generation_dag",
         default_args=default_args,
         schedule_interval="0 6 * * *",
         catchup=False,
         tags=["reporting"]) as dag6:

    report = PythonOperator(task_id="generate_daily_report",
                             python_callable=_generate_daily_report)
