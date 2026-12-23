@echo off
rem OPS-814 layout B (decision 0034) with the Rust ingest image; store runs on D. Same s.env. -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -Rust -NoStore %*
echo.
pause
