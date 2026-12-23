@echo off
chcp 65001 >nul
setlocal
set "DEMO_DIR=%~dp0..\..\data\scratch\ohtsim-demo"
title 관제 발표 시작
cd /d "%DEMO_DIR%"
if errorlevel 1 goto missing
for %%F in ("bin\ohtsim-demo.exe" "scenario-show.csv" "stations-crop.json" "merge_clearance-crop.json" "..\..\ohtsim\map\demo-crop\SMAT_2022_Model_Data_-_LVHM_E_crop.xlsx") do (
  if not exist "%%~F" (
    echo 필요한 파일이 없습니다: %%~F
    goto failed
  )
)
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop'; $rows=@(Get-Content -Encoding UTF8 'scenario-show.csv' | Where-Object { $_.Trim() -and -not $_.Trim().StartsWith('#') } | ConvertFrom-Csv); $faults=@($rows | Where-Object { $_.action -in @('alarm','transfer_fail') }); $expected=@('OHT-0123','OHT-0086','OHT-0152','OHT-0037'); if ($faults.Count -ne 4 -or @($expected | Where-Object { $_ -notin $faults.vehicle }).Count) { Write-Host '발표 CSV가 덮어써졌거나 고장 4건이 빠졌습니다. 시작하지 않습니다.'; exit 1 }; Write-Host '발표 CSV 고장 4건 확인 완료'"
if errorlevel 1 goto failed
echo 서버 연결을 확인합니다...
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop'; try { $null=Invoke-RestMethod 'http://127.0.0.1:18081/api/v1/devices/summary' -TimeoutSec 5; $null=Invoke-RestMethod 'http://127.0.0.1:18080/actuator/health/liveness' -TimeoutSec 5; Write-Host '서버 연결 정상' } catch { Write-Host '수집 또는 조회 서버에 연결할 수 없습니다.'; exit 1 }"
if errorlevel 1 goto failed
if /i "%~1"=="/check" exit /b 0
echo.
echo 관제 화면: http://localhost:5173/#/tour
echo 과거 재생 없이 지금부터 실시간 로그만 보냅니다.
echo 30초: OHT-0123 주행부 고장 지시 / 발생 후 50초 뒤 복구, 시작 약 80초
echo 60초: OHT-0086, OHT-0152, OHT-0037의 다음 이재에서 그리퍼 고장 지시
echo 기존 연습 기록은 삭제되지 않습니다.
set /p "READY=화면을 준비한 뒤 Enter를 누르세요. 취소는 창을 닫으세요: "
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop'; $expected=(Resolve-Path 'bin\ohtsim-demo.exe').Path; Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'ohtsim-demo.exe' -and $_.ExecutablePath -eq $expected -and ($_.CommandLine.Contains('scenario-show.csv') -or $_.CommandLine.Contains('scenario-presentation-draft.csv') -or $_.CommandLine.Contains('scenario-gripper-history.csv')) } | ForEach-Object { Stop-Process -Id $_.ProcessId }"
if errorlevel 1 goto failed
for %%S in (3 2 1) do (
  echo %%S
  timeout /t 1 /nobreak >nul
)
echo.
echo 시작! 지금부터 발표 0초입니다. 시작 시각: %time%
echo 5분 뒤 로그 전송이 끝납니다. 일찍 종료하려면 이 창을 닫으세요.
"bin\ohtsim-demo.exe" ^
  --map "..\..\ohtsim\map\demo-crop\SMAT_2022_Model_Data_-_LVHM_E_crop.xlsx" ^
  --stations stations-crop.json ^
  --scenario scenario-show.csv ^
  --merge-clearance merge_clearance-crop.json ^
  --vehicles 200 ^
  --speed 1 ^
  --transfer-speed 1 ^
  --duration 300s ^
  --seed 7 ^
  --hash-seed 1 ^
  --http http://127.0.0.1:18080/api/v1/logs ^
  --http-batch 1000 ^
  --tick-ms 50 ^
  --quiet ^
  --report
if errorlevel 1 goto failed
echo.
echo 발표 로그 전송이 종료됐습니다.
pause
exit /b 0
:missing
echo 시연 폴더를 찾을 수 없습니다: %DEMO_DIR%
:failed
if /i "%~1"=="/check" exit /b 1
echo 실행하지 못했습니다. 위 메시지를 확인해 주세요.
pause
exit /b 1