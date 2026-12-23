@echo off
rem OPS-817 layout C-prime with the Rust ingest image. This PC (S2): ingest (LAN 18080) + Kafka shard only. -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -Rust -NoLb -ObsLabel dist-app-2 %*
echo.
pause
