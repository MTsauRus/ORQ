@echo off
rem OPS-817 follow-up: Kafka shard (1 broker, replication 1, 24 partitions) like the 11-09 5,000-vehicle run. This PC (S2): ingest (LAN 18080) + Kafka shard + store + api (18081, LB api_pool = S1 + S2). If the Kafka cluster is up, shows lag and asks before taking it down. -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -Shard -Api -ObsLabel dist-app-2 %*
echo.
pause
