@echo off
rem OPS-814 G readiness check (repo, LAN, .wslconfig, images, clock, S reach). Change S IP below if it moves.
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-g-check.ps1" -SIp 192.168.0.7 -LbPort 18600
echo.
pause
