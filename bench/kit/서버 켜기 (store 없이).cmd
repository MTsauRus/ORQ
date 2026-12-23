@echo off
rem OPS-814 layout B (decision 0034): S runs LB + ingest + api + Kafka, no store (D runs it). Opens Kafka HOST listener on LAN. -Build / -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -NoStore %*
echo.
pause
