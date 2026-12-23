@echo off
rem OPS-814 S server one-click with the Rust ingest/store images (QA-916 Java vs Rust). Same s.env as the Java launcher; overlay infra/compose.dist.rust.yml. -Build / -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -Rust %*
echo.
pause
