# OPS-814 발생기(G) 노트북 준비 + S 연결 확인 — 3-G-발생기.md §1~§3 자동화
# 더블클릭: 같은 폴더의 ops814-g-check.cmd
# 직접 실행: powershell -ExecutionPolicy Bypass -File bench\kit\scripts\ops814-g-check.ps1 -SIp 192.168.0.7
# 시험 실행(§4~ prepare/run)은 하지 않는다. namespace 를 소모하므로 사람이 직접 친다.
param(
    [string]$SIp = '192.168.0.7',
    [int]$LbPort = 18600
)

$ErrorActionPreference = 'Continue'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$env:PYTHONIOENCODING = 'utf-8'

# 키트 사본: 저장소 위치는 같은 폴더 repo-path.txt(첫 줄) → 부모 폴더 → 바탕화면 기본 경로 순으로 찾는다.
$RepoRoot = $null
$cands = @()
$rp = Join-Path $PSScriptRoot 'repo-path.txt'
if (Test-Path $rp) { $cands += "$(Get-Content $rp -TotalCount 1)".Trim() }
$cands += (Split-Path -Parent $PSScriptRoot)
$cands += (Join-Path $env:USERPROFILE 'Desktop\ssafy_project\S15P31A508')
foreach ($c in $cands) { if ($c -and (Test-Path (Join-Path $c 'bench\multi_agent'))) { $RepoRoot = (Resolve-Path $c).Path; break } }
if (-not $RepoRoot) { Write-Host "  [실패] 저장소(S15P31A508)를 못 찾음 — $rp 첫 줄에 저장소 경로를 적으세요." -ForegroundColor Red; exit 1 }
Set-Location $RepoRoot

$script:Fails = @()
$script:Warns = @()
function Step($t) { Write-Host ""; Write-Host "== $t" -ForegroundColor Cyan }
function Ok($t)   { Write-Host "  [OK]   $t" -ForegroundColor Green }
function Warn($t) { Write-Host "  [주의] $t" -ForegroundColor Yellow; $script:Warns += $t }
function Fail($t) { Write-Host "  [실패] $t" -ForegroundColor Red; $script:Fails += $t }

# 1. 저장소 · 커밋 ---------------------------------------------------------
Step "1. 저장소 · 커밋 (S · O 와 같아야 함)"
Write-Host "  위치: $RepoRoot"
$branch = git branch --show-current
$head = git log --oneline -1
Write-Host "  브랜치: $branch"
Write-Host "  커밋:   $head"
if (Test-Path 'bench\dist\check_links.py') { Ok "bench/dist/check_links.py 있음" } else { Fail "bench/dist/check_links.py 없음 — OPS-814 도구가 있는 브랜치로 checkout" }
if (Test-Path 'bench\multi_agent\bundle.py') { Ok "bench/multi_agent/bundle.py 있음 (묶음 agent · gzip)" } else { Fail "bench/multi_agent/bundle.py 없음 — 저장소가 예전 버전. git pull (묶음 agent 가 들어간 브랜치)" }
# QA-916 2026-11-03: 기본 발생기는 Rust 이식판(ohtsim-rs-bin-*.zip 을 data\ 에 풀면 data\ohtsim-rs\bin\). Python 원본은 설정 창 '발생기'에서 고를 때만 필요.
if (Test-Path 'data\ohtsim-rs\bin\ohtsim-linux') { Ok "data/ohtsim-rs/bin/ohtsim-linux 있음 (기본 발생기 rust)" } else { Fail "data/ohtsim-rs/bin/ohtsim-linux 없음 — ohtsim-rs-bin-*.zip 을 data\ 에 푼다(팀이 정한 방법으로만 옮길 것). python 발생기를 쓰려면 설정 창 '발생기'를 python 으로" }
if (Test-Path 'data\ohtsim-rs\map') { Ok "data/ohtsim-rs/map/ 있음" } else { Write-Host "  [주의] data/ohtsim-rs/map/ 없음 — 맵 모드(useMap)를 쓸 때만 필요. data\oht-log-simulator\map 을 복사" -ForegroundColor Yellow }
if (Test-Path 'data\oht-log-simulator\ohtsim.pyz') { Ok "data/oht-log-simulator/ohtsim.pyz 있음 (python 발생기, 선택)" } else { Write-Host "  [주의] data/oht-log-simulator/ohtsim.pyz 없음 — python 발생기를 고를 때만 필요" -ForegroundColor Yellow }

# 2. 네트워크 --------------------------------------------------------------
Step "2. 공유기 LAN"
$lan = Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue |
    Where-Object { $_.IPAddress -like '192.168.*' }
$GIp = $null
if ($lan) {
    foreach ($a in $lan) { Write-Host "  $($a.InterfaceAlias): $($a.IPAddress)/$($a.PrefixLength)" }
    $GIp = @($lan)[0].IPAddress
    Ok "이 노트북 <G IP> = $GIp  → S 방화벽 허용 주소와 맞는지 확인"
    $link = if (@($lan)[0].InterfaceAlias -like 'Wi-Fi*') { 'wifi' } else { 'wired' }
    Write-Host "  링크 종류: $link  (run --meta linkType=$link)"
} else {
    Fail "192.168.x.x 주소 없음 — 공유기(ipTIME)에 연결되지 않음"
}
$routes = @(Get-NetRoute -AddressFamily IPv4 -DestinationPrefix 0.0.0.0/0 -ErrorAction SilentlyContinue)
if ($routes.Count -gt 1) {
    Warn "기본 경로가 $($routes.Count)개 ($((($routes | ForEach-Object InterfaceAlias) -join ', '))). 시험 중에는 SSAFY Wi-Fi 등 다른 망을 끊는 것이 안전"
}
Get-NetConnectionProfile -ErrorAction SilentlyContinue | ForEach-Object {
    Write-Host "  프로필: $($_.InterfaceAlias) / $($_.Name) / $($_.NetworkCategory)"
}

# 3. .wslconfig ------------------------------------------------------------
Step "3. Docker 메모리 (.wslconfig)"
$wslPath = Join-Path $env:USERPROFILE '.wslconfig'
$wslWant = "[wsl2]`r`nmemory=24GB`r`nprocessors=16`r`nswap=8GB`r`n"
if (Test-Path $wslPath) {
    $cur = Get-Content $wslPath -Raw
    if ($cur -match 'memory=24GB' -and $cur -match 'processors=16' -and $cur -match 'swap=8GB') {
        Ok "$wslPath 값 일치"
    } else {
        Warn "$wslPath 가 문서 값과 다름 (그대로 둠):`n$cur"
    }
} else {
    [System.IO.File]::WriteAllText($wslPath, $wslWant)
    Ok "$wslPath 새로 만듦"
    Warn "적용하려면 wsl --shutdown 뒤 Docker Desktop 재시작 (모든 컨테이너가 꺼짐)"
}

# 4. Docker · 이미지 -------------------------------------------------------
Step "4. Docker · 이미지"
docker info --format '{{.ServerVersion}}' *> $null
if ($LASTEXITCODE -ne 0) {
    Fail "Docker 엔진에 연결 안 됨 — Docker Desktop 을 켜고 다시 실행"
} else {
    $mem = docker info --format '{{.MemTotal}}' 2>$null
    if ($mem) { Ok ("Docker 실행 중, VM 메모리 {0:N1} GB" -f ([double]$mem / 1GB)) }
    foreach ($img in 'fluent/fluent-bit:5.2.0', 'python:3.12-slim') {
        docker image inspect $img *> $null
        if ($LASTEXITCODE -eq 0) { Ok "$img 있음"; continue }
        Write-Host "  $img 받는 중..."
        docker pull $img
        if ($LASTEXITCODE -eq 0) { Ok "$img 받음" } else { Fail "$img 못 받음 — 인터넷이 되는 망에서 docker pull $img" }
    }
    # QA-916: 자원 수집(06 자원 장) 이미지. 없어도 실험은 되지만 노트북 · 컨테이너 지표가 빠진다.
    foreach ($img in 'gcr.io/cadvisor/cadvisor:v0.52.1', 'prom/node-exporter:v1.8.2') {
        docker image inspect $img *> $null
        if ($LASTEXITCODE -eq 0) { Ok "$img 있음"; continue }
        Write-Host "  $img 받는 중..."
        docker pull $img
        if ($LASTEXITCODE -eq 0) { Ok "$img 받음" } else { Warn "$img 못 받음 — 자원 수집 없이 진행된다. 인터넷이 되는 망에서 docker pull $img" }
    }
}

# 5. 시계 ------------------------------------------------------------------
Step "5. 시계"
w32tm /resync *> $null
if ($LASTEXITCODE -eq 0) { Ok "w32tm /resync 성공" } else { Warn "w32tm /resync 실패 (관리자 권한 · 인터넷 필요). 오프셋은 S 의 verify --clock-sync 에 적을 것" }

# 6. S 도달 ----------------------------------------------------------------
Step "6. S 도달 확인 ($SIp`:$LbPort)"
# 더블클릭은 conda 가 안 켜져 PATH 의 python 이 Store 바로가기(WindowsApps)일 수 있다 → miniforge 우선
$py = Get-Command python -All -ErrorAction SilentlyContinue | Where-Object { $_.Source -notlike '*\WindowsApps\*' } | Select-Object -First 1
$pyExe = if (Test-Path "$env:USERPROFILE\miniforge3\python.exe") { "$env:USERPROFILE\miniforge3\python.exe" } elseif ($py) { $py.Source } else { $null }
if (-not $pyExe) {
    Fail "python 을 찾지 못함"
} else {
    $raw = & $pyExe bench/dist/check_links.py --role generator --lb "http://$SIp`:$LbPort" 2>&1 | Out-String
    $code = $LASTEXITCODE
    Write-Host $raw
    if ($code -eq 0) {
        Ok "LB /healthz · ingest(400 EMPTY_BODY) 도달"
    } else {
        $bodies = ''
        try { $bodies = ((($raw | ConvertFrom-Json).checks | Where-Object { -not $_.ok }).body) -join ' ' } catch { $bodies = $raw }
        if ($bodies -match '10061|refused|거부') {
            Fail "연결 거부 — S 까지는 닿음. S 의 LB 가 127.0.0.1 에 묶임: S env 파일에 OHT_LB_BIND_IP=$SIp 넣고 compose up -d 다시, docker compose -p oht-dist ps 의 PORTS 확인"
        } elseif ($bodies -match 'timed out|시간') {
            $arp = arp -a | Select-String ([regex]::Escape($SIp) + '\s')
            if ($arp) {
                Fail "시간 초과 — S 는 같은 망에 있음(ARP). S 방화벽이 TCP $LbPort 를 막음: 허용 주소에 $GIp 또는 LocalSubnet, 프로필 확인"
            } else {
                Fail "시간 초과 — S($SIp) 가 이 망에서 안 보임. S 의 IP · 공유기 연결 확인"
            }
        } elseif ($bodies -match '502|504') {
            Fail "LB 만 살아 있고 ingest 가 안 뜸 — S 의 ingest readiness 확인"
        } else {
            Fail "check_links 실패 (exit $code) — 위 JSON 확인"
        }
    }
}

# 요약 ---------------------------------------------------------------------
Step "요약"
if ($GIp) { Write-Host "  G IP: $GIp   S LB: http://$SIp`:$LbPort" }
foreach ($w in $script:Warns) { Write-Host "  [주의] $w" -ForegroundColor Yellow }
foreach ($f in $script:Fails) { Write-Host "  [실패] $f" -ForegroundColor Red }
if ($script:Fails.Count -eq 0) {
    Write-Host "  준비 완료. 다음: 3-G-발생기.md §4 config → §5 prepare/preflight/start" -ForegroundColor Green
    exit 0
}
exit 1
