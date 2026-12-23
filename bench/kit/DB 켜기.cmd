@echo off
rem OPS-814 D ClickHouse one-click (network, volume, compose up oht-db, checks, obs agent). -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-d-up.ps1" %*
echo.
pause
