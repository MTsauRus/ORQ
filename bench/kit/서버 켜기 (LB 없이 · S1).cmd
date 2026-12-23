@echo off
rem OPS-817 layout C-prime (decision 0038): LB runs on G. This PC (S1) runs ingest (LAN 18080) + Kafka shard + api (18081); store runs on D. -Down / -Status / -Build / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -NoLb -Api %*
echo.
pause
