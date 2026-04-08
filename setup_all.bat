@echo off
REM =============================================================
REM Smart City Project — Master Setup Script for Windows
REM =============================================================
echo ============================================
echo  Smart City Project — Setup
echo ============================================
echo.

REM -- Step 1: Start Kafka (uses KRaft mode, no Zookeeper needed for Kafka 4.x) --
echo [1/5] Starting Kafka...
cd /d C:\kafka

REM Generate a cluster ID if not already done
if not exist "C:\kafka\kraft-combined-logs" (
    echo Formatting Kafka KRaft storage...
    set KAFKA_CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk
    call bin\windows\kafka-storage.bat format -t %KAFKA_CLUSTER_ID% -c config\kraft\server.properties
)

echo Starting Kafka broker in background...
start "Kafka Broker" cmd /c "C:\kafka\bin\windows\kafka-server-start.bat C:\kafka\config\kraft\server.properties"
timeout /t 10 /nobreak > nul

REM -- Step 2: Create Kafka topics --
echo [2/5] Creating Kafka topics...
call C:\kafka\bin\windows\kafka-topics.bat --create --bootstrap-server localhost:9092 --topic pollution_topic --partitions 3 --replication-factor 1 --if-not-exists
call C:\kafka\bin\windows\kafka-topics.bat --create --bootstrap-server localhost:9092 --topic weather_topic --partitions 3 --replication-factor 1 --if-not-exists
call C:\kafka\bin\windows\kafka-topics.bat --create --bootstrap-server localhost:9092 --topic traffic_topic --partitions 3 --replication-factor 1 --if-not-exists
call C:\kafka\bin\windows\kafka-topics.bat --create --bootstrap-server localhost:9092 --topic alert_topic --partitions 3 --replication-factor 1 --if-not-exists
echo Topics created.

REM -- Step 3: Start Elasticsearch --
echo [3/5] Starting Elasticsearch...
start "Elasticsearch" cmd /c "C:\ELK\elasticsearch\bin\elasticsearch.bat"
timeout /t 15 /nobreak > nul

REM -- Step 4: Activate venv and install dependencies --
echo [4/5] Installing Python dependencies...
cd /d d:\Projects\SmartCity
call C:\smart_city_project\venv\Scripts\activate.bat
pip install -r requirements.txt

REM -- Step 5: Setup Elasticsearch indices --
echo [5/5] Creating Elasticsearch indices...
python storage\elasticsearch_setup.py

echo.
echo ============================================
echo  Setup Complete!
echo ============================================
echo.
echo To start the dashboard:
echo   python dashboard\app.py
echo.
echo To start data ingestion:
echo   python data_ingestion\api_fetcher.py
echo.
echo To start the route API:
echo   python api\route_api.py
echo.
pause
