@echo off
rem Load docker images from docker-images\*.tar (offline). Start Docker Desktop first.
chcp 65001 >nul
for %%f in ("%~dp0docker-images\*.tar") do (
  echo == docker load -i %%~nxf
  docker load -i "%%~ff"
)
echo.
docker images
pause
