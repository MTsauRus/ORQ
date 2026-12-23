@echo off
rem OPS-814 S server one-click when DB is on another PC (profile app + kafka, DB link check, readiness, obs agents). -Build / -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" %*
echo.
pause
