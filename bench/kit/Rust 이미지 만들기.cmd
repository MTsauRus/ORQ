@echo off
rem Build the Rust ingest/store images (oht-ingest-rs:local, oht-store-rs:local) from infra/rust/Dockerfile. Needs internet. -Save writes docker-images\oht-rust-images.tar. -Status
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-rust-build.ps1" %*
echo.
pause
