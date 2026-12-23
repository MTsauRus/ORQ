# OPS-814 · 6대 배치 LB 전용 PC 원클릭(2026-11-12) — LB(nginx, compose.lb.gen.yml) + LB 관측 에이전트(host=lb-1) + 대시보드 화면(compose.dash.yml).
# 더블클릭: bench\kit\LB 켜기 (LB PC · 화면 포함).cmd · 또는 '3 OHT 실험' 창의 'LB 켜기'.
#   bench\kit\scripts\ops814-lb-up.ps1                 띄우고 검사(upstream 도달 · /healthz · 렌더링된 upstream) + 관측 에이전트 + 화면
#   bench\kit\scripts\ops814-lb-up.ps1 -NoDash         화면 없이
#   bench\kit\scripts\ops814-lb-up.ps1 -BuildDash      화면 이미지를 다시 빌드(npm 인터넷 필요. 사내망은 이미지 넣기.cmd 로 tar)
#   bench\kit\scripts\ops814-lb-up.ps1 -Down | -Status
# 값은 '3 OHT 실험' 창의 설정(ops814-settings.json)을 쓴다: S IP(= S1) · S2 IP · LB 포트 · ingest · api 포트 · O 관측기 IP.
# 6대 가이드 §4 를 그대로 자동화했다: genlb.env 의 바인드 · upstream · peer 이름 · max_fails=0, LB 관측 에이전트 env, dash.env 의 바인드 · api upstream.
# 방화벽은 바꾸지 않는다(가이드 §8 표).
[CmdletBinding()]
param([switch]$Down, [switch]$Status, [switch]$NoDash, [switch]$BuildDash, [string]$OIp, [string]$ObsLabel = 'lb-1',
      [string]$DashEnv = 'infra/dist/dash.env', [string]$DashProject = 'oht-dash')
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
if (-not $Status) { Enter-SingleInstance 'lb' }

$dashArgs = @('--env-file', $DashEnv, '-p', $DashProject, '-f', 'infra/compose.dash.yml')
Step "LB PC $(if ($Down) { '내리기' } elseif ($Status) { '상태' } else { '띄우기' }) — LB · LB 관측 에이전트(host=$ObsLabel)$(if (-not $NoDash) { ' · 대시보드 화면' })"
if ($Status) {
    docker compose -p $script:GenLbProject ps
    docker compose -p "$($script:GenLbProject)-obs" ps
    docker compose -p $DashProject ps
    exit 0
}
if ($Down) {
    if (Test-Path $DashEnv) { docker compose @dashArgs down 2>&1 | Out-Null; Ok "화면($DashProject) 내렸다" }
    Stop-GenLb
    Exit-Launcher 0
}

$S = Load-Settings
if ($OIp) { $S.oIp = $OIp; Save-Settings $S }
$S.gLabel = $ObsLabel          # LB 관측 에이전트 host 라벨(발생기 라벨 gen-1 과 따로). 파일에는 저장하지 않는다.
if (-not (Start-DockerDesktop 4)) { Abort "Docker 가 뜨지 않음 — Docker Desktop 오류창이 있으면 Quit(Reset 금지)" }
$lan = Get-LanIp
if (-not $lan) { Abort "192.168.x.x 주소 없음 — 공유기 유선에 연결한 뒤 다시" }
Info "이 PC     : $($lan.IPAddress) ($($lan.InterfaceAlias))$(if ($lan.InterfaceAlias -like 'Wi-Fi*') { ' — 무선이다. LB 는 유선 권장(가이드 §4)' })"
Info "upstream  : S1 $($S.sIp):$([int]$S.ingestPort)$(if ("$($S.s2Ip)".Trim()) { " · S2 $("$($S.s2Ip)".Trim()):$([int]$S.ingestPort)" } else { ' (S2 비어 있음 = 1S)' }) · O http://$($S.oIp):9090"

# 11-09 502 폭주 방지값(가이드 §0): 수동 건강검사 끔. 예전 genlb.env 에 3 이 남아 있으면 0 으로 바꾼다.
$genEnv = Join-Path $script:RepoRoot $script:GenLbEnv
if (Test-Path $genEnv) {
    $t = [IO.File]::ReadAllText($genEnv)
    if ($t -match '(?m)^OHT_LB_UPSTREAM_MAX_FAILS=(?!0\s*$).*$') {
        $t = $t -replace '(?m)^OHT_LB_UPSTREAM_MAX_FAILS=.*$', 'OHT_LB_UPSTREAM_MAX_FAILS=0'
        [IO.File]::WriteAllText($genEnv, $t, (New-Object Text.UTF8Encoding $false)); Info "genlb.env OHT_LB_UPSTREAM_MAX_FAILS → 0 (가이드 §0)"
    }
}
Step "1. LB + LB 관측 에이전트"
if (-not (Start-GenLb $S $lan.IPAddress)) { Abort "LB 를 띄우지 못했다. S1$(if ("$($S.s2Ip)".Trim()) { ' · S2' }) 에서 '서버 켜기 (Rust, 샤드 · S1/S2)' 가 떠 있고, S 방화벽 $([int]$S.ingestPort) 가 이 PC IP($($lan.IPAddress))에 열려 있어야 한다." }

if (-not $NoDash) {
    Step "2. 대시보드 화면 (http://$($lan.IPAddress):18700)"
    if (-not (Test-Path $DashEnv)) { Copy-Item 'infra/dist/examples/dash.env.example' $DashEnv }
    $apiUps = Get-GenLbApiUpstreams $S
    $t = [IO.File]::ReadAllText((Join-Path $script:RepoRoot $DashEnv))
    $t = $t -replace '(?m)^OHT_DASH_BIND_IP=.*$', "OHT_DASH_BIND_IP=$($lan.IPAddress)"
    if ($t -match '(?m)^OHT_DASH_API_UPSTREAMS=') { $t = $t -replace '(?m)^OHT_DASH_API_UPSTREAMS=.*$', "OHT_DASH_API_UPSTREAMS=$apiUps" } else { $t = $t.TrimEnd() + "`nOHT_DASH_API_UPSTREAMS=$apiUps`n" }
    [IO.File]::WriteAllText((Join-Path $script:RepoRoot $DashEnv), $t, (New-Object Text.UTF8Encoding $false))
    Info "dash.env  : 바인드 $($lan.IPAddress) · api [$apiUps]"
    $img = "$(docker image ls -q oht-dash:local 2>$null)".Trim()
    $up = @('up', '-d'); if ($BuildDash -or -not $img) { $up += '--build'; Info "화면 이미지 빌드(npm 인터넷 필요 — 사내망은 이미지 넣기.cmd 로 oht-dash:local tar)" }
    $out = docker compose @dashArgs @up 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { Warn "화면 up 실패(LB 는 떠 있음): $($out | Select-Object -Last 3)" }
    else {
        $code = Invoke-CurlRetry -Url "http://$($lan.IPAddress):18700/healthz" -CodeOnly
        if ($code -eq '200') { Ok "화면 http://$($lan.IPAddress):18700 (/healthz 200)" } else { Warn "화면 /healthz → $code — docker compose -p $DashProject logs" }
    }
}

Step "끝"
Info "발생기 PC(G1 · G2) 설정 창: 'LB 를 이 PC(G)에' 해제 · 'S 서버 IP : LB 포트' 칸에 이 LB $($lan.IPAddress):$([int]$S.lbPort) (가이드 §5-3)"
Info "방화벽(관리자, 한 번): 18600 ← G1 · G2, 18700 ← 팀 PC (가이드 §4-1 · §4-3 · §8)"
Info "관측: O 의 00 관측 연결 점검에 host=$ObsLabel(lb) 가 보이면 맞다. 내리기: LB 켜기 (LB PC · 화면 포함).cmd -Down"
Exit-Launcher 0
