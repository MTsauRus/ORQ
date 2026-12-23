@echo off
rem OPS-814 O observer one-click (Docker, compose up oht-obs, runbook 5 checks). -Down / -Status
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-o-up.ps1" %*
echo.
pause
