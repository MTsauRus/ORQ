@echo off
rem OPS-817 layout C-prime (decision 0038): LB runs on G. This PC (S2) runs ingest (LAN 18080) + Kafka shard only; store runs on D. -Down / -Status / -Build / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -NoLb -ObsLabel dist-app-2 %*
echo.
pause
