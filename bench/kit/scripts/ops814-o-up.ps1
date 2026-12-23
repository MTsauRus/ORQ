# OPS-814 관측기(O) 원클릭 — 런북 2-O-관측기.md §3 · §5 · §7 자동화. 더블클릭: 부하테스트용\관측기 켜기.cmd
#   bench\kit\scripts\ops814-o-up.ps1            띄우고 §5 검사
#   bench\kit\scripts\ops814-o-up.ps1 -Down      내리기(volume 유지)
#   bench\kit\scripts\ops814-o-up.ps1 -Status    상태만
# 1. .env 없으면 예시 복사 후 멈춤  2. Docker 없으면 켬(깨진 소켓 치움)  3. 바인드 IP 가 이 PC 주소가 아니면 127.0.0.1 로 임시
# 4. up 재시도(Windows 바인딩 오류)  5. Grafana healthy → 401 · database=ok 검사 → 주소 출력
[CmdletBinding()]
param([switch]$Down, [switch]$Status)
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
if (-not $Status) { Enter-SingleInstance 'observer' }

$envFile = 'infra/observability/.env'
$compose = @('--env-file', $envFile, '-p', 'oht-obs', '-f', 'infra/compose.observability.yml')

Step "관측기(O) $(if ($Down) { '내리기' } elseif ($Status) { '상태' } else { '띄우기' })"
if (-not (Test-Path $envFile)) {
    Copy-Item 'infra/observability/obs.env.example' $envFile
    Warn "infra/observability/.env 를 예시로 만들었다. OHT_OBS_BIND_IP 와 OHT_OBS_GRAFANA_ADMIN_PASSWORD 를 고친 뒤 다시 실행."
    notepad $envFile
    exit 2
}
$cfg = Read-EnvFile $envFile
$bind = if ($cfg['OHT_OBS_BIND_IP']) { $cfg['OHT_OBS_BIND_IP'] } else { '127.0.0.1' }
$promPort = if ($cfg['OHT_OBS_PROMETHEUS_PORT']) { $cfg['OHT_OBS_PROMETHEUS_PORT'] } else { '9090' }
$grafPort = if ($cfg['OHT_OBS_GRAFANA_PORT']) { $cfg['OHT_OBS_GRAFANA_PORT'] } else { '3000' }

if (-not (Start-DockerDesktop 4)) { Abort "Docker 가 뜨지 않음. Docker Desktop 오류창이 있으면 Quit 을 누르고(Reset 금지) 다시 실행. 4.97 미만이면 업데이트." }
Ok "Docker $(docker version --format '{{.Server.Version}}')"

if ($Status) { docker compose @compose ps; exit 0 }
if ($Down) { docker compose @compose down; Ok "내렸다(volume 유지)"; Exit-Launcher 0 }

$mine = @(Get-NetIPAddress -AddressFamily IPv4 | Select-Object -ExpandProperty IPAddress)
if ($bind -ne '0.0.0.0' -and $mine -notcontains $bind) {
    Warn ".env 의 OHT_OBS_BIND_IP=$bind 가 이 PC 주소($($mine -join ', '))에 없다 — 팀 공유기 Wi-Fi 인지 확인. 이번만 127.0.0.1 로 띄운다(.env 는 그대로)."
    $bind = '127.0.0.1'; $env:OHT_OBS_BIND_IP = $bind
} else { Remove-Item Env:OHT_OBS_BIND_IP -ErrorAction SilentlyContinue }
Remove-Item Env:OHT_OBS_PROMETHEUS_PORT -ErrorAction SilentlyContinue

docker compose @compose config --quiet
if ($LASTEXITCODE -ne 0) { Abort "compose 설정 검사 실패 — .env 확인" }
if (-not (Invoke-ComposeUpRetry -ComposeArgs $compose -Containers @('oht-obs-prometheus-1', 'oht-obs-grafana-1') -Tries 6)) {
    Abort "up 이 계속 실패. 포트 $promPort/$grafPort 점유(netstat -ano) 또는 Windows 바인딩 오류(트러블슈팅-20261030 참고: down → up, 안 되면 재부팅)"
}
for ($i = 0; $i -lt 12; $i++) { if ((docker inspect --format '{{.State.Health.Status}}' oht-obs-grafana-1 2>$null) -eq 'healthy') { break }; Start-Sleep -Seconds 5 }
docker compose @compose ps

Step "런북 §5 검사"
$ready = Invoke-CurlRetry -Url "http://$bind`:$promPort/-/ready" -CodeOnly
$health = Invoke-CurlRetry -Url "http://$bind`:$grafPort/api/health"
$fail = 0
if ($ready -eq '401') { Ok "Prometheus 무인증 /-/ready → 401 (기대값)" } else { Warn "Prometheus /-/ready → $ready (401 이어야)"; $fail++ }
if ($health -match '"database":\s*"ok"') { Ok "Grafana /api/health → database=ok" } else { Warn "Grafana /api/health → $health"; $fail++ }
if ($fail) { Abort "검사 실패 — docker compose -p oht-obs logs" }

$S = Load-Settings
if ($S.oIp -ne $bind) { $S.oIp = $bind; Save-Settings $S; Info "설정 oIp = $bind 로 저장(발생기 관측 에이전트가 이 주소로 보냄)" }
Write-Host ""
Write-Host "  관측 화면   http://$bind`:$grafPort/d/oht-obs-check   (보기는 로그인 없음 · 편집은 admin)" -ForegroundColor Cyan
Write-Host "  S agent.env  OHT_OBS_REMOTE_URL=http://$bind`:$promPort/api/v1/write" -ForegroundColor Cyan
Write-Host "  실험 뒤 기록 python bench/obs/archive_experiment.py --last 2h --label <실험이름>" -ForegroundColor Cyan
Exit-Launcher 0
