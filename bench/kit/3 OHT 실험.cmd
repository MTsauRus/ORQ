@echo off
rem OPS-814 G experiment launcher (settings window, fire)
start "" powershell -NoProfile -ExecutionPolicy Bypass -STA -WindowStyle Hidden -File "%~dp0scripts\ops814-gui.ps1"
