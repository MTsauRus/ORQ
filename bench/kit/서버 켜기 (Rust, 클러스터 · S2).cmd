@echo off
rem BUF-312/313 Kafka cluster. This PC (S2): ingest (LAN 18080) + Kafka broker 2 + store + api (18081, OPS-821: LB api_pool = S1 + S2). Shared values: infra\dist\cluster\kafka-cluster.env. Start S1 first. -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -ClusterNode 2 -Api -ObsLabel dist-app-2 %*
echo.
pause
