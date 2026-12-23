@echo off
rem BUF-312/313 Kafka cluster. This PC (S1): ingest (LAN 18080) + Kafka broker 1 + store + api (18081). Shared values: infra\dist\cluster\kafka-cluster.env. Start the LB PC controller first. -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -ClusterNode 1 -Api %*
echo.
pause
