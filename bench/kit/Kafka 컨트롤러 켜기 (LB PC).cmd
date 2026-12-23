@echo off
rem BUF-312/313 Kafka controller 3 (kafka-3) on the LB PC. Start before S1/S2. Addresses: infra\dist\cluster\kafka-cluster.env. -Down / -Status
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\kafka-controller-up.ps1" %*
echo.
pause
