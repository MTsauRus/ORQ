@echo off
rem OPS-817 layout C-prime with the Rust ingest image. This PC (S1): ingest (LAN 18080) + Kafka shard + api (18081). Same s.env. -Down / -Status / -NoObs
chcp 65001 >nul
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\ops814-s-up.ps1" -Rust -NoLb -Api %*
echo.
pause
