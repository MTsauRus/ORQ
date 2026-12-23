@echo off
rem OPS-814 G generator one-click (prepare, preflight, simulator, baseline, agents, obs agent). Does NOT fire. Click ONCE.
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-g-up.ps1" %*
echo.
pause
