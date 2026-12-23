@echo off
rem OPS-814 layout B (decision 0034): D runs ClickHouse + store. DB up/checks, then store (project oht-dist, Kafka on S) + obs agent (dist-d-store). -Down / -Status / -Build / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-d-up.ps1" -Store %*
echo.
pause
