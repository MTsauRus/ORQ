# OPS-814 런처 공통 — 다른 ops814-*.ps1 이 dot-source 한다(. "$PSScriptRoot\ops814-common.ps1").
# 설정 읽기 · python · bench.multi_agent 호출 · Docker Desktop 기동(깨진 소켓 치우기 포함) · 발생기 관측 에이전트(G→O) · 현재 namespace 상태 파일.
# 비밀번호는 출력하지 않는다. 저장소 bench\kit\scripts\ 에 있다(git pull 로 갱신).
# 저장소 위치: 이 폴더의 세 단계 위(bench\kit\scripts → 저장소) → repo-path.txt(첫 줄, 키트를 밖으로 복사했을 때) → 바탕화면 기본 경로.
# 설정 · 현재 namespace 상태는 저장소 밖 추적 안 되는 data\scratch\QA-915\kit\ 에 둔다(PC마다 다르고 pull 로 덮이면 안 됨).

function Resolve-RepoRoot {
    $cands = @((Join-Path $PSScriptRoot '..\..\..'))
    $f = Join-Path $PSScriptRoot 'repo-path.txt'
    if (Test-Path $f) { $cands += "$(Get-Content $f -TotalCount 1)".Trim() }
    $cands += (Split-Path -Parent $PSScriptRoot)
    $cands += (Join-Path $env:USERPROFILE 'Desktop\ssafy_project\S15P31A508')
    foreach ($c in $cands) { if ($c -and (Test-Path (Join-Path $c 'bench\multi_agent'))) { return (Resolve-Path $c).Path } }
    Write-Host "  [중단] 저장소(S15P31A508)를 못 찾음 — $f 첫 줄에 저장소 경로를 적으세요." -ForegroundColor Red
    exit 1
}
$script:RepoRoot = Resolve-RepoRoot
$script:QaRoot = Join-Path $script:RepoRoot 'data\scratch\QA-915'
$script:KitStateDir = Join-Path $script:QaRoot 'kit'
New-Item -ItemType Directory -Force $script:KitStateDir | Out-Null
$script:LogDir = Join-Path $script:QaRoot 'launcher-logs'
$script:CsvPath = Join-Path $script:QaRoot '실험기록.csv'
$script:SettingsPath = Join-Path $script:KitStateDir 'ops814-settings.json'
$script:StatePath = Join-Path $script:KitStateDir 'ops814-current.json'
# 예전 키트(바탕화면 부하테스트용\scripts 등)에서 넘어올 때 그 설정(gLabel 등)을 한 번만 가져온다
if (-not (Test-Path $script:SettingsPath)) {
    foreach ($old in @((Join-Path $PSScriptRoot 'ops814-settings.json'), (Join-Path $env:USERPROFILE 'Desktop\부하테스트용\scripts\ops814-settings.json'), (Join-Path $script:RepoRoot '.claude\ops814-settings.json'))) {
        if (Test-Path $old) { Copy-Item $old $script:SettingsPath; break }
    }
}
$script:ObsEnvPath = Join-Path $script:RepoRoot 'infra\observability\.env'
$script:Transcript = $null

[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$env:PYTHONIOENCODING = 'utf-8'

function Step($t) { Write-Host ""; Write-Host "== $t" -ForegroundColor Cyan }
function Info($t) { Write-Host "  $t" }
function Ok($t)   { Write-Host "  [OK]   $t" -ForegroundColor Green }
function Warn($t) { Write-Host "  [주의] $t" -ForegroundColor Yellow }
function Exit-Launcher([int]$Code = 0) {
    # GUI 는 창을 -NoExit 로 열어 두므로 프로세스가 안 끝난다 → 여기서 잠금(뮤텍스)을 반드시 풀고 나간다.
    if ($script:InstanceMutex) { try { $script:InstanceMutex.ReleaseMutex() } catch { }; try { $script:InstanceMutex.Dispose() } catch { }; $script:InstanceMutex = $null }
    if ($script:Transcript) { try { Stop-Transcript | Out-Null } catch { }; $script:Transcript = $null }
    exit $Code
}
function Abort($t) {
    Write-Host ""; Write-Host "  [중단] $t" -ForegroundColor Red
    Exit-Launcher 1
}
function Fwd($p) { return ($p -replace '\\', '/') }

# ---- 한 번에 하나만(더블클릭 두 번 · GUI 버튼 연타 방지) --------------------------------
function Enter-SingleInstance([string]$Name) {
    # 같은 이름의 런처가 이미 돌고 있으면 바로 끝낸다. 뮤텍스는 이 프로세스가 끝나면 풀린다.
    $created = $false
    $script:InstanceMutex = New-Object System.Threading.Mutex($true, "Local\ops814-$Name", [ref]$created)
    if (-not $created) {
        Write-Host ""; Write-Host "  [중단] $Name 이(가) 이미 다른 창에서 실행 중입니다. 그 창이 끝날 때까지 기다리세요(두 번 누르지 않기)." -ForegroundColor Red
        exit 3
    }
}

# ---- 설정 ------------------------------------------------------------------
function Get-DefaultSettings {
    return [ordered]@{
        vehicles = 3; mode = 'realtime'; durationSec = 300; drainTimeoutSec = 300; profile = 'peak'
        sIp = '192.168.0.7'; lbPort = 18600; oIp = '192.168.0.6'; gLabel = 'gen-1'
        # OPS-817 배치 C′(결정 0038): LB 를 이 PC(G)에 둔다. 그러면 sIp = S1 의 ingest 주소, s2Ip = S2(비우면 S1 한 대 = 1S 기준선),
        # 발생기 목적지 = 이 PC LAN IP:lbPort(hairpin). ingestPort · apiPort 는 S 가 LAN 에 연 호스트 포트(split-s2.yml).
        lbOnG = $false; s2Ip = ''; ingestPort = 18080; apiPort = 18081
        linkType = 'auto'; stopOthers = $true; stopAfter = $false; archiveAfter = $true
        # QA-915 묶음 agent: Fluent Bit 하나가 장비 N대를 맡는다(1 = 장비별 agent). gzip = agent http output 압축
        # QA-916 2026-11-03: 묶음 100대는 Fluent Bit 프로세스 청크 상한(storage.max_chunks_up 128)에 걸렸었다. 지금은 prepare 가 장비 수 × 4 로 자동 주입
        # (bundle.py, docs/known-issues/fluent-bit-max-chunks-up.md). 손으로 덮어쓰려면 env OHT_KIT_MAX_CHUNKS_UP(0 = 자동값)
        devicesPerAgent = 100; agentCompress = 'gzip'
        # 발생기(ohtsim) 프로세스 수. 0 = 자동(코어 수). 1 이면 코어 1개라 대수가 많으면 실시간을 못 따라간다
        simWorkers = 0
        # QA-916 발생 폴더. volume = Docker 볼륨(기본). bind = data\scratch 폴더(예전) — 대수가 많으면 Windows 폴더 쓰기가 막힌다
        runsStorage = 'volume'
        # 11-09: 메모리 예측 상한(%). 도구의 70% 게이트를 이 값으로 바꾼다(python 에 OHT_KIT_MEM_THRESHOLD_PCT 로 전달). 100 = 끄기.
        # 실패한 실행의 기록이 최신이 되면 예측이 실제보다 커져 막힐 수 있다.
        memThresholdPct = 70
        # 발생기 여러 대로 나눌 때 PC 마다 다르게: 장비 ID 접두어 · seed
        devicePrefix = 'OHT'; seed = 1
        # QA-916 2026-11-03: 발생기 구현. rust = data\ohtsim-rs\bin\ohtsim-linux(Rust 이식판) · python = data\oht-log-simulator\ohtsim.pyz
        generator = 'rust'
        # 2026-11-10: 발생기 맵 모드(bench/multi_agent config useMap → runner --map <ohtsimHome>\map\*.xlsx). 대시보드 지도에 차량을 레일 맵 위로
        # 올려 볼 때 true. 기본 true(설정 창 '맵 모드' 체크).
        useMap = $true
    }
}
function Load-Settings {
    $S = Get-DefaultSettings
    if (Test-Path $script:SettingsPath) {
        try {
            $saved = Get-Content $script:SettingsPath -Raw | ConvertFrom-Json
            foreach ($k in @($S.Keys)) { if ($null -ne $saved.$k) { $S[$k] = $saved.$k } }
        } catch { Warn "설정 파일을 읽지 못해 기본값을 씀: $($script:SettingsPath)" }
    }
    return $S
}
function Save-Settings($S) {
    [IO.File]::WriteAllText($script:SettingsPath, ($S | ConvertTo-Json), (New-Object Text.UTF8Encoding $false))
}

# ---- python · 도구 ----------------------------------------------------------
function Get-Python {
    if (Test-Path "$env:USERPROFILE\miniforge3\python.exe") { return "$env:USERPROFILE\miniforge3\python.exe" }
    $py = Get-Command python -All -ErrorAction SilentlyContinue | Where-Object { $_.Source -notlike '*\WindowsApps\*' } | Select-Object -First 1
    if ($py) { return $py.Source }
    return $null
}
$script:Py = Get-Python

function Invoke-Tool {
    param([string[]]$ToolArgs)
    $raw = & $script:Py -m bench.multi_agent @ToolArgs 2>&1 | ForEach-Object { "$_" } | Out-String
    $code = $LASTEXITCODE
    $json = $null
    $i = $raw.IndexOf('{'); $j = $raw.LastIndexOf('}')
    if ($i -ge 0 -and $j -gt $i) { try { $json = $raw.Substring($i, $j - $i + 1) | ConvertFrom-Json } catch { } }
    [pscustomobject]@{ Code = $code; Json = $json; Raw = $raw }
}
function ToolMsg($r) { if ($r.Json -and $r.Json.message) { "$($r.Json.error): $($r.Json.message)" } else { $r.Raw.Trim() } }

# ---- Docker ----------------------------------------------------------------
function Test-Docker { docker info --format '{{.ServerVersion}}' *> $null; return ($LASTEXITCODE -eq 0) }

function Clear-StaleDockerSockets {
    # Docker Desktop 4.9x 이전 버그: 비정상 종료 뒤 남은 AF_UNIX 소켓 파일을 지우지 못해 기동이 죽는다(트러블슈팅-20261030).
    # Docker 가 안 떠 있을 때만, 지우지 않고 이름을 바꾼다(되돌릴 수 있음).
    $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
    foreach ($t in @("$env:LOCALAPPDATA\Docker\run", "$env:LOCALAPPDATA\docker-secrets-engine")) {
        if (Test-Path $t) {
            try { Rename-Item -Path $t -NewName ((Split-Path $t -Leaf) + ".stale-$stamp") -ErrorAction Stop; Info "치움: $t → *.stale-$stamp" }
            catch { Warn "치우지 못함(열린 파일?): $t — $($_.Exception.Message)" }
        }
    }
}

function Start-DockerDesktop([int]$WaitMinutes = 4) {
    if (Test-Docker) { return $true }
    $cands = @()
    $cli = (Get-Command docker -ErrorAction SilentlyContinue).Source
    if ($cli) { $cands += Join-Path (Split-Path (Split-Path (Split-Path $cli))) 'Docker Desktop.exe' }
    $cands += Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\Docker Desktop.exe'
    $cands += Join-Path $env:ProgramFiles 'Docker\Docker\Docker Desktop.exe'
    $dd = $cands | Where-Object { Test-Path $_ } | Select-Object -First 1
    if (-not $dd) { return $false }
    if (-not (Get-Process -Name 'Docker Desktop' -ErrorAction SilentlyContinue)) { Clear-StaleDockerSockets }
    Info "Docker Desktop 을 켜는 중 (최대 $WaitMinutes 분)..."
    Start-Process $dd
    $deadline = (Get-Date).AddMinutes($WaitMinutes)
    while (-not (Test-Docker)) {
        if ((Get-Date) -gt $deadline) { return $false }
        Start-Sleep -Seconds 5
    }
    return $true
}

function Invoke-ComposeUpRetry {
    # Windows Docker Desktop 의 일시 포트 바인딩 오류(invalid pointer address) — 같은 up 을 다시 친다.
    param([string[]]$ComposeArgs, [string[]]$Containers, [int]$Tries = 6)
    for ($i = 1; $i -le $Tries; $i++) {
        $out = docker compose @ComposeArgs up -d 2>&1 | ForEach-Object { "$_" }
        $upCode = $LASTEXITCODE
        $okAll = $true
        foreach ($c in $Containers) { if (-not (docker port $c 2>$null)) { $okAll = $false } }
        if ($okAll -and $upCode -eq 0) { return $true }
        Warn "up 재시도 $i/$Tries ($($out | Select-Object -Last 1))"
        Start-Sleep -Seconds 8
    }
    return $false
}

# ---- 망 ----------------------------------------------------------------------
function Get-LanIp {
    $lan = @(Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue | Where-Object { $_.IPAddress -like '192.168.*' })
    if ($lan.Count -eq 0) { return $null }
    $pick = $lan | Where-Object { $_.InterfaceAlias -notlike 'vEthernet*' } | Select-Object -First 1
    if (-not $pick) { $pick = $lan[0] }
    return $pick
}
function Invoke-CurlRetry {
    # 이 PC 의 일시 winsock 오류(0 ms 만에 "Could not connect")는 곧바로 다시 치면 된다 → 최대 4번.
    param([string]$Url, [int]$Tries = 4, [switch]$CodeOnly)
    for ($i = 1; $i -le $Tries; $i++) {
        if ($CodeOnly) { $out = curl.exe --noproxy "*" --max-time 5 -sS -o NUL -w "%{http_code}" $Url 2>$null }
        else { $out = (curl.exe --noproxy "*" --max-time 5 -sS $Url 2>$null) -join "`n" }
        if ($LASTEXITCODE -eq 0 -and $out -and $out -ne '000') { return $out }
        Start-Sleep -Seconds 2
    }
    return $out
}
function Test-Tcp([string]$Ip, [int]$Port, [int]$Ms = 3000) {
    $tcp = New-Object Net.Sockets.TcpClient
    try { return ($tcp.ConnectAsync($Ip, $Port).Wait($Ms) -and $tcp.Connected) } catch { return $false } finally { $tcp.Close() }
}

# ---- 관측기(O) 계정 · 질의 ----------------------------------------------------
function Read-EnvFile([string]$Path) {
    $cfg = @{}
    if (Test-Path $Path) {
        # env 파일은 UTF-8(BOM 없음). Windows PowerShell 5.1 기본(cp949)으로 읽으면 한글 주석 다음 줄의 키가 사라진다(BUF-313 에서 발견 —
        # 있는 키를 없다고 보고 예시값을 덧붙이던 원인).
        Get-Content $Path -Encoding UTF8 | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $cfg[$k.Trim()] = $v.Trim().Trim('"').Trim("'") }
    }
    return $cfg
}
function Get-ObsSecretsDir {
    $cfg = Read-EnvFile $script:ObsEnvPath
    $rel = if ($cfg['OHT_OBS_SECRETS_DIR']) { $cfg['OHT_OBS_SECRETS_DIR'] } else { './observability/secrets.example' }
    if ([IO.Path]::IsPathRooted($rel)) { return (Resolve-Path $rel).Path }
    return (Resolve-Path (Join-Path (Join-Path $script:RepoRoot 'infra') $rel)).Path
}
function Get-ObsAuth {
    # O 의 Prometheus 를 읽을 계정(grafana). 비밀번호는 secrets 폴더 파일에서 읽고 어디에도 쓰지 않는다.
    $cfg = Read-EnvFile $script:ObsEnvPath
    $user = if ($cfg['OHT_OBS_GRAFANA_DS_USER']) { $cfg['OHT_OBS_GRAFANA_DS_USER'] } else { 'grafana' }
    $pwFile = Join-Path (Get-ObsSecretsDir) "$user.password"
    if (-not (Test-Path $pwFile)) { return $null }
    $pw = (Get-Content $pwFile -Raw).Trim()
    return 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("$user`:$pw"))
}
function Invoke-PromQuery([string]$OIp, [string]$Query, [int]$Port = 9090) {
    # 라벨 값은 작은따옴표로 쓴다(count(up{host='gen-1'})). PowerShell 5.1 이 curl.exe 에 넘길 때 안쪽 큰따옴표를 벗겨 PromQL 문법 오류가 났다(11-09).
    # 11-09: O 가 이 PC 면 192.168.0.6:9090 은 Docker Desktop 포트 프록시라 연결이 간헐적으로 즉시 거절된다(curl 7, 5번에 1번꼴). 1초 간격 3번까지 다시 시도.
    $auth = Get-ObsAuth
    if (-not $auth) { return $null }
    for ($try = 1; $try -le 3; $try++) {
        try {
            $txt = curl.exe --noproxy "*" -sS --max-time 10 -H "Authorization: $auth" --data-urlencode "query=$Query" "http://$OIp`:$Port/api/v1/query" 2>$null
            if ($LASTEXITCODE -eq 0 -and $txt) {
                $r = ($txt -join '') | ConvertFrom-Json
                if ($r.status -eq 'success') { return @($r.data.result) }
                return $null                       # 질의 자체가 틀린 것(parse error 등)은 다시 시도해도 같다
            }
        } catch { }
        if ($try -lt 3) { Start-Sleep -Seconds 1 }
    }
    return $null
}

# ---- 발생기 관측 에이전트(G→O) -------------------------------------------------
function Get-ObsProject([string]$Ns) { return "qa915-a-$Ns-obs" }
# QA-916: 노트북 · 컨테이너 자원 수집(cAdvisor · node-exporter · container-info). 이미지가 이 PC 에 있으면 켠다.
# 없으면 끈 채로 두고 알린다(오프라인 PC 에서 받으려다 관측 에이전트 전체가 실패하지 않게). 끄려면 OHT_KIT_RESOURCES=off.
$script:ResourceImages = @('gcr.io/cadvisor/cadvisor:v0.52.1', 'prom/node-exporter:v1.8.2', 'python:3.12-slim')
function Test-ResourceImages {
    if ($env:OHT_KIT_RESOURCES -eq 'off') { Info "자원 수집 끔(OHT_KIT_RESOURCES=off)"; return $false }
    $missing = @($script:ResourceImages | Where-Object { docker image inspect $_ *> $null; $LASTEXITCODE -ne 0 })
    if ($missing.Count -gt 0) { Warn "자원 수집 이미지 없음: $($missing -join ', ') — 노트북 · 컨테이너 지표 없이 진행(06 자원 장이 빈다). '이미지 넣기' 로 넣는다."; return $false }
    return $true
}
function Write-GObsEnv([string]$Ns, $S, [bool]$Resources = $false) {
    $path = Join-Path $script:QaRoot "$Ns\obs.env"
    $secrets = Fwd (Get-ObsSecretsDir)
    $lines = @(
        "# ops814-g-up 이 만든 발생기 관측 에이전트 env (compose/obs.yml 용)",
        "OHT_OBS_REMOTE_URL=http://$($S.oIp):9090/api/v1/write",
        "OHT_OBS_HOST_LABEL=$($S.gLabel)",
        "OHT_OBS_AGENT_USER=agent",
        "OHT_OBS_SECRETS_DIR=$secrets",
        "OHT_OBS_RESOURCES=$(if ($Resources) { 'on' } else { 'off' })",
        "OHT_OBS_PROMETHEUS_IMAGE=prom/prometheus:v3.13.5"
    )
    [IO.File]::WriteAllText($path, (($lines -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
    return $path
}
function Wait-GroupNetworks([string]$Ns, [int]$Seconds = 120) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    $want = @("qa915-a-$Ns-sim_default", "qa915-a-$Ns-g01_default")
    while ((Get-Date) -lt $deadline) {
        $have = @(docker network ls --format '{{.Name}}')
        $missing = @($want | Where-Object { $have -notcontains $_ })
        if ($missing.Count -eq 0) { return $true }
        Start-Sleep -Seconds 5
    }
    return $false
}
function Start-GObsAgent([string]$Ns, $S) {
    $yml = Join-Path $script:QaRoot "$Ns\compose\obs.yml"
    if (-not (Test-Path $yml)) { Warn "compose/obs.yml 없음(prepare 가 v0.5 이상이어야 함) — 관측 에이전트 생략"; return $false }
    if (-not (Wait-GroupNetworks $Ns 120)) { Warn "그룹 네트워크(qa915-a-$Ns-g01_default · -sim_default)가 아직 없음 — 관측 에이전트 생략"; return $false }
    $res = Test-ResourceImages
    $envFile = Write-GObsEnv $Ns $S $res
    $proj = Get-ObsProject $Ns
    $profile = if ($res) { @('--profile', 'resources') } else { @() }
    $out = docker compose --env-file $envFile -p $proj -f $yml @profile up -d 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { Warn "관측 에이전트 up 실패: $($out | Select-Object -Last 2)"; return $false }
    Ok "관측 에이전트 $proj 기동 → http://$($S.oIp):9090 (host=$($S.gLabel), 자원 수집 $(if ($res) { '켬' } else { '끔' }))"
    return $true
}
# O 쪽에서 host 라벨이 보이는지(기본 최대 60초). 상태 파일을 쓴 **뒤에** 부른다 — 11-09 에 이 대기가 발사 가능 시점을 2분 반 늦췄다(질의 따옴표 버그 + 포트 프록시 간헐 거절).
# O 의 .env 가 이 PC 에 없으면 건너뛴다(G 와 O 가 다른 PC). 첫 remote_write 는 WAL 재생으로 몇 초~1분 걸릴 수 있다.
function Wait-GObsVisible($S, [int]$Seconds = 60) {
    if (-not (Get-ObsAuth)) { Info "O 계정 파일이 이 PC 에 없어 O 쪽 확인은 생략(대시보드 07 관측 경로에서 확인)"; return $true }
    $proj = Get-ObsProject $(if ($S.namespace) { $S.namespace } else { '<ns>' })
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        $r = Invoke-PromQuery $S.oIp "count(up{host='$($S.gLabel)'})"
        if ($r -and @($r).Count -gt 0) { Ok "O 에 host=$($S.gLabel) 대상 $(@($r)[0].value[1])개 보임"; return $true }
        Start-Sleep -Seconds 5
    }
    Warn "O 에 host=$($S.gLabel) 이 ${Seconds}초 안에 안 보임 — 발사는 가능하다. O 의 9090 방화벽 · 비밀번호(secrets) · 주소($($S.oIp)) 확인. docker compose -p $proj logs obs-agent"
    return $false
}
# ---- OPS-817 배치 C′: 이 PC(G)의 LB(compose.lb.gen.yml, project oht-genlb) + LB 지표용 관측 에이전트(oht-genlb-obs) ----
$script:GenLbEnv = 'infra/lb/genlb.env'
$script:GenLbProject = 'oht-genlb'
function Get-GenLbArgs { return @('--env-file', $script:GenLbEnv, '-p', $script:GenLbProject, '-f', 'infra/compose.lb.gen.yml') }
function Get-GenLbUpstreams($S) {
    $u = "$($S.sIp):$([int]$S.ingestPort)"
    if ("$($S.s2Ip)".Trim()) { $u += " $("$($S.s2Ip)".Trim()):$([int]$S.ingestPort)" }
    return $u
}
# OPS-821 · 조회 api_pool: S1 은 항상, S2 는 적었고 그 api 포트가 열려 있을 때만(클러스터 S2 는 -Api 로 18081 을 연다).
# Kafka 샤드 배치(클러스터 아님)의 S2 에는 api 가 없으므로 넣지 않는다 — 넣으면 요청 절반이 연결 거부 뒤 S1 로 넘어간다.
function Get-GenLbApiUpstreams($S) {
    $u = "$($S.sIp):$([int]$S.apiPort)"
    $s2 = "$($S.s2Ip)".Trim()
    if ($s2) {
        if (Test-Tcp $s2 ([int]$S.apiPort) 3000) { $u += " ${s2}:$([int]$S.apiPort)" }
        else { Info "S2 api $s2`:$([int]$S.apiPort) 연결 안 됨 → api_pool 은 S1 만(S2 를 클러스터 런처(-Api)로 띄웠으면 방화벽 $([int]$S.apiPort) 확인)" }
    }
    return $u
}
# LB 지표 peer 라벨 이름(route.lua · OHT_LB_PEER_NAMES): 첫 upstream = S1, 둘째 = S2. 대시보드 03 「서버별」이 IP 대신 이 이름으로 그린다.
function Get-GenLbPeerNames($S) {
    $n = "$($S.sIp)=S1"
    if ("$($S.s2Ip)".Trim()) { $n += " $("$($S.s2Ip)".Trim())=S2" }
    return $n
}
function Write-GenLbEnv($S, [string]$LanIp, [string]$ApiUpstreams) {
    # 없으면 예시로 만들고, 설정 창이 정하는 다섯 값(바인드 · 포트 · upstream 둘 · peer 이름)은 매번 덮어쓴다. 나머지 줄(시간 제한 · 이미지)은 손으로 고친 값 유지.
    $path = Join-Path $script:RepoRoot $script:GenLbEnv
    if (-not (Test-Path $path)) { Copy-Item (Join-Path $script:RepoRoot 'infra/lb/examples/genlb.env.example') $path }
    $text = [IO.File]::ReadAllText($path)
    if (-not $ApiUpstreams) { $ApiUpstreams = Get-GenLbApiUpstreams $S }
    $set = [ordered]@{
        OHT_LB_BIND_IP = $LanIp; OHT_LB_PORT = "$([int]$S.lbPort)"
        OHT_LB_INGEST_UPSTREAMS = (Get-GenLbUpstreams $S); OHT_LB_API_UPSTREAMS = $ApiUpstreams
        OHT_LB_PEER_NAMES = (Get-GenLbPeerNames $S)
    }
    foreach ($k in $set.Keys) {
        # 같은 키 줄은 전부 지우고 한 번만 쓴다(11-09: 반복 실행 때 OHT_LB_PEER_NAMES 가 세 번 붙은 적이 있다). 첫 등장 자리에 두고, 없던 키는 끝에 붙인다.
        $lines = [System.Collections.Generic.List[string]]($text -split "`r?`n")
        $idx = -1
        for ($i = $lines.Count - 1; $i -ge 0; $i--) { if ($lines[$i] -like "$k=*") { $idx = $i; $lines.RemoveAt($i) } }
        if ($idx -ge 0) { $lines.Insert($idx, "$k=$($set[$k])") } else { while ($lines.Count -gt 0 -and $lines[$lines.Count - 1] -eq '') { $lines.RemoveAt($lines.Count - 1) }; $lines.Add("$k=$($set[$k])") }
        $text = (($lines -join "`n").TrimEnd("`n")) + "`n"
    }
    [IO.File]::WriteAllText($path, $text, (New-Object Text.UTF8Encoding $false))
    return $path
}
function Start-GenLb($S, [string]$LanIp) {
    $apiUps = Get-GenLbApiUpstreams $S
    $envPath = Write-GenLbEnv $S $LanIp $apiUps
    $args = Get-GenLbArgs
    $port = [int]$S.lbPort
    Info "LB env    : $($script:GenLbEnv) (바인드 $LanIp`:$port · ingest_pool [$(Get-GenLbUpstreams $S)] · api_pool [$apiUps])"
    docker compose @args config --quiet
    if ($LASTEXITCODE -ne 0) { Warn "compose.lb.gen.yml 설정 검사 실패 — $($script:GenLbEnv) 확인"; return $false }
    # upstream 이 닿는지. S1 은 필수, S2 는 적었으면 필수(1S 기준선은 S2 를 비운다).
    foreach ($u in (Get-GenLbUpstreams $S) -split ' ') {
        $h, $pt = $u -split ':', 2
        if (Test-Tcp $h ([int]$pt) 3000) { Ok "upstream $u 연결됨" }
        else { Warn "upstream $u 에 연결 안 됨 — 그 S 에서 '서버 켜기 (LB 없이 · S1/S2)' 가 떠 있고 방화벽 $pt 가 이 PC IP 에 열렸는지 확인"; return $false }
    }
    if (-not (Invoke-ComposeUpRetry -ComposeArgs $args -Containers @("$($script:GenLbProject)-lb-1") -Tries 12)) {
        Warn "LB up 이 계속 실패 — 포트 $port 점유(netstat -ano) 또는 Windows 바인딩 오류. docker compose -p $($script:GenLbProject) logs lb"; return $false
    }
    $code = Invoke-CurlRetry -Url "http://$LanIp`:$port/healthz" -CodeOnly
    if ($code -ne '200') { Warn "LB /healthz → $code (200 이어야). docker compose -p $($script:GenLbProject) logs lb"; return $false }
    # sh -c 안의 따옴표가 PowerShell → docker 로 넘어가며 깨져 grep 이 표준입력을 기다리며 멈췄다(11-09). 파일만 cat 하고 여기서 거른다.
    $rendered = @((docker compose @args exec -T lb cat /etc/nginx/conf.d/00-oht-upstreams.conf 2>$null) | Where-Object { "$_" -match '^\s*server ' } | ForEach-Object { "$_".Trim() }) -join ' · '
    Ok "LB http://$LanIp`:$port/healthz → 200 · upstream: $rendered"
    # LB 지표(lb:9464 · peer 라벨)용 관측 에이전트. 발생기 관측 에이전트(qa915-a-<ns>-obs)와 별개 project 라 namespace 와 무관하게 LB 수명을 따른다.
    $obsEnv = Join-Path $script:KitStateDir "$($script:GenLbProject)-obs.env"
    $lines = @(
        "# ops814 G 런처가 만든 LB 관측 에이전트 env (infra/compose.obs-agent.yml 용 · OPS-817)",
        "OHT_OBS_REMOTE_URL=http://$($S.oIp):9090/api/v1/write",
        "OHT_OBS_HOST_LABEL=$($S.gLabel)",
        "OHT_OBS_AGENT_USER=agent",
        "OHT_OBS_SECRETS_DIR=$(Fwd (Get-ObsSecretsDir))",
        "OHT_OBS_TARGETS=genlb",
        "OHT_OBS_RESOURCES=off",
        "OHT_OBS_PIPELINE_NETWORK=$($script:GenLbProject)_default"
    )
    [IO.File]::WriteAllText($obsEnv, (($lines -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
    $out = docker compose --env-file $obsEnv -p "$($script:GenLbProject)-obs" -f infra/compose.obs-agent.yml up -d 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { Warn "LB 관측 에이전트 up 실패(LB 는 떠 있음): $($out | Select-Object -Last 2)" } else { Ok "LB 관측 에이전트 $($script:GenLbProject)-obs (lb:9464 · host=$($S.gLabel))" }
    return $true
}
function Stop-GenLb {
    $obsEnv = Join-Path $script:KitStateDir "$($script:GenLbProject)-obs.env"
    if (Test-Path $obsEnv) { docker compose --env-file $obsEnv -p "$($script:GenLbProject)-obs" -f infra/compose.obs-agent.yml down 2>&1 | Out-Null }
    if (Test-Path (Join-Path $script:RepoRoot $script:GenLbEnv)) { docker compose @(Get-GenLbArgs) down 2>&1 | Out-Null } else { docker compose -p $script:GenLbProject down 2>&1 | Out-Null }
    Ok "LB(oht-genlb) 내렸다"
}

function Stop-GObsAgent([string]$Ns) {
    $proj = Get-ObsProject $Ns
    $yml = Join-Path $script:QaRoot "$Ns\compose\obs.yml"
    $envFile = Join-Path $script:QaRoot "$Ns\obs.env"
    # 자원 수집 서비스(profile resources)도 같이 멈추게 profile 을 붙인다(안 떠 있으면 아무 일도 없다).
    if ((Test-Path $yml) -and (Test-Path $envFile)) { docker compose --env-file $envFile -p $proj -f $yml --profile resources stop 2>&1 | Out-Null }
    else { docker compose -p $proj --profile resources stop 2>&1 | Out-Null }
}

# ---- 현재 namespace 상태(띄우기 ↔ 발사 사이) ---------------------------------------
function Load-State { if (Test-Path $script:StatePath) { try { return (Get-Content $script:StatePath -Raw | ConvertFrom-Json) } catch { return $null } } return $null }
function Save-State($obj) { [IO.File]::WriteAllText($script:StatePath, ($obj | ConvertTo-Json -Depth 5), (New-Object Text.UTF8Encoding $false)) }
function Clear-State { Remove-Item $script:StatePath -ErrorAction SilentlyContinue }
# 띄워 둔 발생기(상태 파일)와 지금 설정의 차이. 값은 '발생기 켜기' 때 고정되므로, 다르면 발사해도 설정값이 쓰이지 않는다.
# 상태 파일에 없는 키(옛 버전이 띄운 것)는 비교하지 않는다.
function Get-SettingsDiff($cur, $s) {
    $labels = [ordered]@{
        vehicles = '대수'; devicesPerAgent = '장비/agent'; agentCompress = '압축'; simWorkers = '발생기 프로세스'; runsStorage = '발생 폴더'; devicePrefix = '장비 ID 접두어'; seed = 'seed'; generator = '발생기'; useMap = '맵 모드'; mode = '모드'
        durationSec = '생성 시간(초)'; drainTimeoutSec = '전송 대기(초)'; profile = '프로파일'; sIp = 'S IP'; lbPort = 'LB 포트'; oIp = 'O IP'; gLabel = 'host 라벨'
    }
    foreach ($k in $labels.Keys) {
        if ($null -eq $cur.PSObject.Properties[$k]) { continue }
        $running = "$($cur.$k)"; $wanted = "$($s[$k])"
        if ($running -ne $wanted) { "$($labels[$k]): 떠 있는 값 $running → 설정 값 $wanted" }
    }
}

# ---- Docker 네트워크 주소 풀(재발 방지) -----------------------------------------------
# Docker Desktop 기본 풀: 172.17~172.31 /16 (15개) 를 다 쓰면 192.168.0.0/20 부터 배정 → S(192.168.0.7)로 가는 컨테이너 트래픽이
# 가상망으로 빠진다(2026-10-30 preflight target_outside_docker_subnets). namespace 하나가 네트워크 3개(sim · g01 · obs)를 쓴다.
function Get-DockerNetworkTable {
    $rows = @()
    foreach ($n in (docker network ls --format '{{.Name}}')) {
        if ($n -in 'bridge', 'host', 'none') { continue }
        $subnet = (docker network inspect -f '{{range .IPAM.Config}}{{.Subnet}}{{end}}' $n 2>$null)
        $running = [int](docker network inspect -f '{{len .Containers}}' $n 2>$null)
        $rows += [pscustomobject]@{ Name = $n; Subnet = "$subnet"; Running = $running }
    }
    return $rows
}
function Remove-StaleQa915Networks {
    # 실행 중 컨테이너가 없는 qa915-* 네트워크(끝난 실험)만 지운다. volume · 컨테이너는 건드리지 않는다.
    $removed = @()
    foreach ($r in (Get-DockerNetworkTable | Where-Object { $_.Name -like 'qa915-*' -and $_.Running -eq 0 })) {
        docker network rm $r.Name 2>&1 | Out-Null
        if ($LASTEXITCODE -eq 0) { $removed += "$($r.Name)($($r.Subnet))" }
    }
    return $removed
}
function Assert-AddressPoolRoom([int]$Need = 3) {
    # 172.x 풀에 빈 슬롯이 Need 개 이상인지. 모자라면 새 네트워크가 192.168.0.0/20 에 떨어져 S 와 겹친다 → 중단하고 정리 명령을 알려 준다.
    $t = Get-DockerNetworkTable
    $used172 = @($t | Where-Object { $_.Subnet -match '^172\.(1[7-9]|2[0-9]|3[01])\.' }).Count + 1   # +1 = bridge(172.17)
    $free = 15 - $used172
    if ($free -ge $Need) { Info "Docker 주소 풀: 172.x 빈 슬롯 $free 개 (필요 $Need)"; return }
    $cands = $t | Where-Object { $_.Subnet -match '^172\.' -and $_.Running -eq 0 } | ForEach-Object { $_.Name }
    Warn "Docker 172.x 주소 풀이 거의 찼다(빈 슬롯 $free, 필요 $Need). 이대로 띄우면 새 네트워크가 192.168.0.0/20 에 배정돼 S 로 못 간다."
    if ($cands) { Info "실행 컨테이너가 없는 옛 네트워크(지워도 됨, compose 가 다시 만든다):"; foreach ($c in $cands) { Info "  docker network rm $c" } }
    Info "근본 해결: Docker Desktop → Settings → Docker Engine 에 default-address-pools 를 10.x 로(트러블슈팅-20261030 참고)"
    Abort "주소 풀 정리 뒤 다시 실행"
}
function Resolve-SubnetConflicts($preflightJson) {
    # preflight 의 target_outside_docker_subnets 가 꼽은 네트워크 중 실행 컨테이너가 없는 것은 지운다. 하나라도 못 지우면 $false.
    $chk = $preflightJson.checks | Where-Object { $_.name -eq 'target_outside_docker_subnets' }
    if (-not $chk -or $chk.ok) { return $true }
    $all = $true
    foreach ($c in @($chk.conflicts)) {
        $name = ("$c" -split '\s+')[0]
        $running = [int](docker network inspect -f '{{len .Containers}}' $name 2>$null)
        if ($running -eq 0) {
            docker network rm $name 2>&1 | Out-Null
            if ($LASTEXITCODE -eq 0) { Ok "S 대역과 겹치는 옛 네트워크 제거: $c" } else { Warn "제거 실패: $c"; $all = $false }
        } else { Warn "겹치는 네트워크 $c 에 실행 중 컨테이너 $running 개 — 그 project 를 먼저 내려야 한다"; $all = $false }
    }
    return $all
}

# ---- 떠 있는 다른 QA-915 namespace 정지 ------------------------------------------
function Stop-OtherNamespaces([string]$Keep, $S) {
    $running = @(docker ps --filter label=oht.qa915.namespace --format '{{.Labels}}' |
        ForEach-Object { if ($_ -match 'oht\.qa915\.namespace=([a-z0-9-]+)') { $Matches[1] } } | Sort-Object -Unique | Where-Object { $_ -ne $Keep })
    if ($running.Count -eq 0) { Ok "떠 있는 이전 실험 없음"; return }
    foreach ($ns in $running) {
        $lock = Join-Path $script:QaRoot "$ns\lock"
        if (Test-Path $lock) {
            try { $holder = (Get-Content $lock -Raw | ConvertFrom-Json).pid } catch { $holder = $null }
            $hp = if ($holder) { Get-Process -Id $holder -ErrorAction SilentlyContinue } else { $null }
            if ($hp -and $hp.ProcessName -like 'python*') { Abort "$ns 실험이 아직 진행 중 (pid $holder). 끝난 뒤 다시" }
        }
    }
    if (-not $S.stopOthers) { Abort "떠 있는 실험: $($running -join ', '). 발생기 포트가 겹치므로 먼저 정지하거나 '이전 실험 자동 정지'를 켤 것" }
    foreach ($ns in $running) {
        $m = Fwd (Join-Path $script:QaRoot "$ns\manifest.json")
        if (-not (Test-Path $m)) { Warn "$ns manifest 없음 — 직접 정지 필요"; continue }
        Invoke-Tool @('unlock', '--manifest', $m) | Out-Null
        $r = Invoke-Tool @('stop', '--manifest', $m, '--simulator')
        Stop-GObsAgent $ns
        if ($r.Code -eq 0) { Ok "$ns 정지 (컨테이너 $(@($r.Json.stopped).Count)개 + 관측 에이전트)" } else { Warn "$ns 정지 실패 — $(ToolMsg $r)" }
    }
}
