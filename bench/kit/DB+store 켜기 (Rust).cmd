@echo off
rem OPS-814 layout B (decision 0034), Rust store image (oht-store-rs:local). Same db.env as "DB+store 켜기.cmd". -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-d-up.ps1" -Store -Rust %*
echo.
pause
