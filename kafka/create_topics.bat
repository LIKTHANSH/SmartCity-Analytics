@echo off
REM =============================================================
REM Smart City — Kafka Topic Creation Script (Windows)
REM Run this AFTER Kafka broker is running
REM =============================================================

SET KAFKA_HOME=C:\kafka
SET BOOTSTRAP=localhost:9092

echo Creating Kafka topics for Smart City project...

echo Creating pollution_topic...
%KAFKA_HOME%\bin\windows\kafka-topics.bat --create --bootstrap-server %BOOTSTRAP% --topic pollution_topic --partitions 3 --replication-factor 1 --if-not-exists

echo Creating weather_topic...
%KAFKA_HOME%\bin\windows\kafka-topics.bat --create --bootstrap-server %BOOTSTRAP% --topic weather_topic --partitions 3 --replication-factor 1 --if-not-exists

echo Creating traffic_topic...
%KAFKA_HOME%\bin\windows\kafka-topics.bat --create --bootstrap-server %BOOTSTRAP% --topic traffic_topic --partitions 3 --replication-factor 1 --if-not-exists

echo Creating alert_topic...
%KAFKA_HOME%\bin\windows\kafka-topics.bat --create --bootstrap-server %BOOTSTRAP% --topic alert_topic --partitions 3 --replication-factor 1 --if-not-exists

echo.
echo Listing all topics:
%KAFKA_HOME%\bin\windows\kafka-topics.bat --list --bootstrap-server %BOOTSTRAP%

echo.
echo Topic creation complete!
pause
