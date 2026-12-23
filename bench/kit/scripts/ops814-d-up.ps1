# OPS-814 DB(D) 원클릭 — docs/infra/standalone-db.md 의 독립 ClickHouse 기동 · 검사 자동화. 더블클릭: bench\kit\DB 켜기.cmd
#   bench\kit\scripts\ops814-d-up.ps1                 띄우고 검사 + 관측 에이전트(D→O)
#   bench\kit\scripts\ops814-d-up.ps1 -Down           내리기(관측 에이전트 → DB. 데이터 volume · 네트워크 유지)
#   bench\kit\scripts\ops814-d-up.ps1 -Status         상태만
#   bench\kit\scripts\ops814-d-up.ps1 -NoObs          관측 에이전트 없이
#   bench\kit\scripts\ops814-d-up.ps1 -OIp 192.168.0.6   관측기 주소를 바꿔 저장
#   bench\kit\scripts\ops814-d-up.ps1 -Store          결정 0034 배치 B: DB 옆에 store 도 띄운다(프로젝트 oht-dist, overlay compose.dist.external-db.yml + compose.dist.split-d.yml).
#                                                      Kafka 는 S(db.env 의 OHT_DIST_KAFKA_BOOTSTRAP=<S IP>:19692) — S 가 먼저 떠 있어야 한다('서버 켜기 (store 없이)').
#   bench\kit\scripts\ops814-d-up.ps1 -Store -Rust    store 를 Rust 이미지(oht-store-rs:local)로.  -Store -Build 는 Java store 이미지를 이 PC 에서 빌드.
#   OPS-817 배치 C′(결정 0038 v0.3, 2026-11-09): store 는 S1 · S2 가 각자 띄우고 **이 PC 는 ClickHouse 만** — 'DB 켜기.cmd' 로 끝. -Store 는 쓰지 않는다
#                                                      (D 에 store 가 떠 있으면 S 의 store 와 같은 소비 그룹이라 파티션을 나눠 읽는다 → 이 런처가 경고한다).
#   (v0.2 되돌림용 · 삭제하지 않음) db.env 에 OHT_DIST_KAFKA_BOOTSTRAP_2=<S2 IP>:19692 가 있으면 -Store 가 store-2(두 번째 Kafka 샤드)도 같이 띄운다(--profile store2-on-d).
#                                                      S 는 그때 -NoLb -NoStore 로 띄운다. 더블클릭: bench\kit\DB+store 켜기.cmd · DB+store 켜기 (Rust).cmd
# 1. db.env 없으면 4대용 예시로 만듦(LAN IP 채움)  2. Docker 없으면 켬  3. 바인드 IP · 포트 · 볼륨 공유 검사  4. 네트워크 · 볼륨 준비
# 5. up 재시도(Windows 바인딩 오류)  6. healthy → /ping · 계정 · 테이블 검사 → S 에 넣을 주소 출력  7. (-Store) S Kafka 연결 확인 → store up → readiness  8. 관측 에이전트
# 볼륨은 묻지 않고 만들지 않는다(빈 DB 로 착각하지 않게). 방화벽은 바꾸지 않는다. down -v 는 쓰지 않는다.
# 어떤 배치 · 구현으로 띄웠는지는 data\scratch\QA-915\kit\ops814-d-layout.txt(db · store-java · store-rust)에 남겨 -Down · -Status 가 같은 overlay 로 동작한다.
[CmdletBinding()]
param(
    [switch]$Down, [switch]$Status, [switch]$NoObs, [switch]$CreateVolume, [switch]$Store, [switch]$Rust, [switch]$Build,
    [string]$OIp, [string]$EnvFile = 'infra/dist/db.env', [string]$Project = 'oht-db', [string]$ObsLabel = 'dist-d', [string]$StoreProject = 'oht-dist'
)
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
if (-not $Status) { Enter-SingleInstance 'db' }

# 결정 0034: 마지막으로 띄운 배치. -Down · -Status 에 -Store/-Rust 를 안 붙여도 같은 overlay 로 동작한다.
$layoutPath = Join-Path $script:KitStateDir 'ops814-d-layout.txt'
if (($Down -or $Status) -and -not $Store -and (Test-Path $layoutPath)) {
    $prevLayout = "$(Get-Content $layoutPath -TotalCount 1)".Trim()
    if ($prevLayout -like 'store-*') { $Store = $true }
    if ($prevLayout -eq 'store-rust') { $Rust = $true }
}
$impl = if ($Rust) { 'rust' } else { 'java' }
$layout = if ($Store) { "store-$impl" } else { 'db' }
$compose = @('--env-file', $EnvFile, '-p', $Project, '-f', 'infra/compose.db.yml')
$container = "$Project-clickhouse-1"
# store(배치 B): rust overlay 의 environment !override 뒤에 external-db 가 와야 DB 주소가 oht-db 로 남는다(compose.dist.split-d.yml 머리말).
$storeCompose = @('--env-file', $EnvFile, '-p', $StoreProject, '-f', 'infra/compose.dist.yml')
if ($Rust) { $storeCompose += @('-f', 'infra/compose.dist.rust.yml') }
$storeCompose += @('-f', 'infra/compose.dist.external-db.yml', '-f', 'infra/compose.dist.split-d.yml', '--profile', 'store-on-d')
$storeContainer = "$StoreProject-store-1"
# store 의 공정 비교 키(S 의 s.env 와 같은 값이어야 한다). 없으면 4pc-db.env.example 의 값을 덧붙인다.
$storeFairKeys = @('OHT_DIST_KAFKA_BOOTSTRAP', 'OHT_DIST_CLICKHOUSE_URL', 'OHT_DIST_STORE_JAVA_OPTS', 'OHT_DIST_STORE_MEM_LIMIT', 'OHT_DIST_STORE_CONCURRENCY',
                   'OHT_DIST_STORE_MAX_POLL_RECORDS', 'OHT_DIST_STORE_FETCH_MIN_SIZE', 'OHT_DIST_STORE_FETCH_MAX_WAIT')
$obsProject = "$Project-obs"
$obsEnv = Join-Path $script:KitStateDir "$obsProject.env"
$obsCompose = @('--env-file', $obsEnv, '-p', $obsProject, '-f', 'infra/compose.obs-agent.yml')
# QA-916: 내리기 · 상태는 자원 수집 서비스(profile resources)까지 포함한다. 올리기는 이미지가 있을 때만 profile 을 붙인다.
$obsComposeAll = $obsCompose + @('--profile', 'resources')

Step "DB(D) $(if ($Down) { '내리기' } elseif ($Status) { '상태' } else { '띄우기' })$(if ($Store) { " + store($impl, 배치 B · 결정 0034)" })"
if ($Store -and -not ($Down -or $Status)) {
    Warn "배치 C′(결정 0038 v0.3, 2026-11-09)에서는 store 를 S1 · S2 가 각자 띄우고 이 PC 는 ClickHouse 만이다('DB 켜기.cmd'). 이 런처(-Store)는 배치 B(결정 0034) 또는 배치 C′ v0.2 되돌림(S 를 -NoLb -NoStore 로 띄운 경우)에서만 쓴다. S 에 store 가 떠 있는 채로 여기서도 띄우면 같은 소비 그룹(oht-store-v1)이 파티션을 나눠 읽는다."
}
if (-not (Test-Path $EnvFile)) {
    if ($Down -or $Status) { Abort "$EnvFile 없음 — 먼저 한 번 켜서 만든다" }
    $text = [IO.File]::ReadAllText((Join-Path $script:RepoRoot 'infra/dist/examples/4pc-db.env.example'))
    $lan = Get-LanIp
    if ($lan) { $text = $text -replace '(?m)^OHT_DIST_CLICKHOUSE_BIND_IP=.*$', "OHT_DIST_CLICKHOUSE_BIND_IP=$($lan.IPAddress)" }
    [IO.File]::WriteAllText((Join-Path $script:RepoRoot $EnvFile), $text, (New-Object Text.UTF8Encoding $false))
    if (-not $lan) {
        Warn "192.168.x.x 주소를 못 찾았다. $EnvFile 의 바인드 IP 를 고친 뒤 다시 실행."
        notepad $EnvFile
        Exit-Launcher 2
    }
    Info "$EnvFile 를 만들었다(바인드 $($lan.IPAddress))"
}
$cfg = Read-EnvFile $EnvFile
foreach ($k in 'OHT_DB_VOLUME', 'OHT_DB_IMAGE') { if (-not $cfg[$k]) { Abort "$EnvFile 에 $k 가 없다" } }
# OPS-817 배치 C′ v0.2(되돌림용): 두 번째 샤드(S2 Kafka)용 store-2. 키가 있으면 profile 을 더한다. 내리기 · 상태는 안 떠 있어도 무해하므로 항상 붙인다.
# v0.3(현재 결정)에서는 store 가 S1 · S2 에 있어 이 경로를 쓰지 않는다 — 아래에서 경고한다.
$bootstrap2 = if ($Store) { "$($cfg['OHT_DIST_KAFKA_BOOTSTRAP_2'])".Trim() } else { '' }
$storeContainers = @($storeContainer)
if ($bootstrap2 -or $Down -or $Status) { $storeCompose += @('--profile', 'store2-on-d') }
if ($bootstrap2) { $storeContainers += "$StoreProject-store-2-1" }
$vol = $cfg['OHT_DB_VOLUME']
$image = $cfg['OHT_DB_IMAGE']
$net = if ($cfg['OHT_DB_NETWORK']) { $cfg['OHT_DB_NETWORK'] } else { 'oht-db-net' }
$bind = if ($cfg['OHT_DIST_CLICKHOUSE_BIND_IP']) { $cfg['OHT_DIST_CLICKHOUSE_BIND_IP'] } else { '127.0.0.1' }
$port = if ($cfg['OHT_DIST_CLICKHOUSE_HOST_PORT']) { $cfg['OHT_DIST_CLICKHOUSE_HOST_PORT'] } else { '18623' }
$dbUser = if ($cfg['OHT_CLICKHOUSE_USER']) { $cfg['OHT_CLICKHOUSE_USER'] } else { 'oht' }
$dbPass = if ($cfg['OHT_CLICKHOUSE_PASSWORD']) { $cfg['OHT_CLICKHOUSE_PASSWORD'] } else { 'oht_local_dev' }

if (-not (Start-DockerDesktop 4)) { Abort "Docker 가 뜨지 않음. Docker Desktop 오류창이 있으면 Quit 을 누르고(Reset 금지) 다시 실행." }
Ok "Docker $(docker version --format '{{.Server.Version}}')"

if ($Status) {
    docker compose @compose ps
    if ($Store) { docker compose @storeCompose ps }
    if (Test-Path $obsEnv) { docker compose @obsComposeAll ps }
    exit 0
}
if ($Down) {
    Warn "서버(S)의 $(if ($Store) { 'api' } else { 'store · api' }) 를 먼저 멈춘 뒤 내리는 순서다(발생기 → 관측 에이전트 → S → DB)."
    if (Test-Path $obsEnv) { docker compose @obsComposeAll down; Ok "관측 에이전트 내렸다" }
    if ($Store) {
        # store 가 oht-db-net 에 붙어 있으면 DB 쪽 네트워크 정리가 막힌다 → store 먼저.
        docker compose @storeCompose down
        if ($LASTEXITCODE -ne 0) { Abort "store 내리기 실패 — docker compose -p $StoreProject ps" }
        Ok "store 내렸다(프로젝트 $StoreProject)"
    }
    docker compose @compose down
    if ($LASTEXITCODE -ne 0) { Abort "DB 내리기 실패 — docker compose -p $Project ps" }
    Ok "DB 내렸다(볼륨 $vol · 네트워크 $net 유지)"
    Exit-Launcher 0
}

# ---- 바인드 IP · 포트 ------------------------------------------------------------
if ($bind -eq '0.0.0.0') { Abort "OHT_DIST_CLICKHOUSE_BIND_IP=0.0.0.0 금지(로그 원문이 흐른다). 이 PC 의 시험 LAN IP 를 적는다." }
$mine = @(Get-NetIPAddress -AddressFamily IPv4 | Select-Object -ExpandProperty IPAddress)
if ($bind -eq '127.0.0.1') { Warn "바인드가 127.0.0.1 이라 다른 PC 의 서버(S)는 못 붙는다(같은 PC 시험용). 4대 배치면 $EnvFile 에 이 PC LAN IP 를 적는다." }
elseif ($mine -notcontains $bind) { Abort "$EnvFile 의 바인드 IP $bind 가 이 PC 주소($($mine -join ', '))에 없다. IP 가 바뀌었으면 고치고 S 의 OHT_DIST_CLICKHOUSE_URL 도 같이 고친다." }
$alreadyUp = "$(docker port $container 2>$null)" -ne ''
if (-not $alreadyUp) {
    $busy = @(Get-NetTCPConnection -State Listen -LocalPort ([int]$port) -ErrorAction SilentlyContinue | Where-Object { $_.LocalAddress -in $bind, '0.0.0.0', '::' })
    if ($busy.Count -gt 0) { Abort "포트 $bind`:$port 를 이미 쓰는 프로세스가 있다(기존 통합 DB?). docker ps --format '{{.Names}} {{.Ports}}' 로 확인." }
}

# ---- 볼륨: 없으면 묻고, 다른 DB 가 쓰고 있으면 중단 --------------------------------------
docker volume inspect $vol *> $null
if ($LASTEXITCODE -ne 0) {
    Warn "데이터 볼륨 $vol 이 이 PC 에 없다. 새로 만들면 빈 DB 로 시작한다(기존 데이터를 쓰려던 거면 이름이 틀린 것)."
    $yes = $CreateVolume
    if (-not $yes) { $yes = (Read-Host "  빈 볼륨 $vol 을 새로 만들까요? (Y/N)") -match '^[Yy]' }
    if (-not $yes) { Abort "볼륨을 만들지 않았다. $EnvFile 의 OHT_DB_VOLUME 을 확인. docker volume ls" }
    docker volume create $vol | Out-Null
    if ($LASTEXITCODE -ne 0) { Abort "볼륨 생성 실패: $vol" }
    Ok "빈 볼륨 생성: $vol"
} else {
    $users = @(docker ps -a --filter "volume=$vol" --format '{{.Names}}|{{.State}}' | Where-Object { $_ -and $_ -notlike "$container|*" })
    $running = @($users | Where-Object { $_ -like '*|running' })
    if ($running.Count -gt 0) { Abort "볼륨 $vol 을 다른 컨테이너가 쓰는 중: $($running -join ', '). 한 볼륨에 DB 둘은 안 된다 — 전환 절차는 docs/infra/standalone-db.md" }
    if ($users.Count -gt 0) { Warn "볼륨 $vol 을 물고 있는 멈춘 컨테이너: $($users -join ', '). 이 DB 를 쓰는 동안 다시 켜지 않는다." }
    Ok "기존 볼륨 사용: $vol"
}

# ---- 네트워크 · 이미지 ------------------------------------------------------------
docker network inspect $net *> $null
if ($LASTEXITCODE -ne 0) {
    Assert-AddressPoolRoom 2
    docker network create $net | Out-Null
    if ($LASTEXITCODE -ne 0) { Abort "네트워크 생성 실패: $net" }
    Ok "네트워크 생성: $net"
} else { Ok "네트워크 있음: $net" }
docker image inspect $image *> $null
if ($LASTEXITCODE -ne 0) { Warn "이미지 $image 가 이 PC 에 없다. 인터넷이 없으면 '이미지 넣기.cmd' 를 먼저 실행." }

# ---- 기동 · 검사 ----------------------------------------------------------------
docker compose @compose config --quiet
if ($LASTEXITCODE -ne 0) { Abort "compose 설정 검사 실패 — $EnvFile 확인" }
if (-not (Invoke-ComposeUpRetry -ComposeArgs $compose -Containers @($container) -Tries 12)) {
    Abort "up 이 계속 실패. 포트 $port 점유(netstat -ano) 또는 Windows 바인딩 오류(같은 명령 재실행, 안 되면 Docker Desktop 재시작)"
}
$health = ''
for ($i = 0; $i -lt 36; $i++) {
    $health = docker inspect --format '{{.State.Health.Status}}' $container 2>$null
    if ($health -eq 'healthy') { break }
    Start-Sleep -Seconds 5
}
if ($health -ne 'healthy') { Abort "DB 가 healthy 가 안 됨($health) — docker compose -p $Project logs clickhouse" }
docker compose @compose ps

Step "DB 검사"
$base = "http://$bind`:$port"
$dbAuth = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("$dbUser`:$dbPass"))
function Invoke-DbQuery([string]$Sql) {
    # 이 PC 의 일시 winsock 오류 대비 Invoke-CurlRetry 와 같이 다시 친다. 비밀번호는 출력하지 않는다.
    for ($t = 1; $t -le 4; $t++) {
        $out = (curl.exe --noproxy "*" --max-time 10 -sS -H "Authorization: $dbAuth" --data-binary $Sql "$base/" 2>$null) -join "`n"
        if ($LASTEXITCODE -eq 0) { return $out }
        Start-Sleep -Seconds 2
    }
    return $null
}
$ping = Invoke-CurlRetry -Url "$base/ping"
if ("$ping".Trim() -ne 'Ok.') { Abort "$base/ping 응답이 이상함: $ping" }
Ok "$base/ping → Ok."
$tables = Invoke-DbQuery "SELECT name FROM system.tables WHERE database = 'oht' AND name IN ('logs', 'logs_v2') ORDER BY name FORMAT TSV"
if ($null -eq $tables -or $tables -match 'Exception|Code:') { Abort "계정 질의 실패(사용자 $dbUser) — 기존 볼륨이면 $EnvFile 의 계정이 그 데이터의 계정과 같아야 한다" }
$names = @("$tables" -split "`n" | Where-Object { $_ })
if ($names.Count -eq 0) { Abort "oht 스키마 테이블이 없다 — docker compose -p $Project logs clickhouse" }
Ok "계정 $dbUser 질의 성공 · 테이블 $($names -join ', ')"
if ($names -notcontains 'logs_v2') { Warn "oht.logs_v2 가 없다. init 스크립트는 빈 볼륨에서만 돈다 — 기존 볼륨이면 스키마를 따로 올려야 한다." }
$rows = Invoke-DbQuery "SELECT sum(rows) FROM system.parts WHERE database = 'oht' AND active FORMAT TSV"
Info "저장 행 수(병합 전 중복 포함): $("$rows".Trim())"

# ---- 결정 0034 배치 B: store 를 DB 옆에 ----------------------------------------------------
$kafkaBootstrap = ''
if ($Store) {
    Step "store(D) 띄우기 — 구현 $impl"
    # 공정 비교 키 보충(S 의 s.env 와 같은 값. 바꿔도 되지만 지우면 다시 붙는다)
    $missing = @($storeFairKeys | Where-Object { -not $cfg.ContainsKey($_) })
    if ($missing.Count -gt 0) {
        $example = Read-EnvFile (Join-Path $script:RepoRoot 'infra/dist/examples/4pc-db.env.example')
        $add = @("", "# 배치 B store 설정(결정 0034) — ops814-d-up 이 $(Get-Date -Format 'yyyy-MM-dd HH:mm') 에 예시값으로 덧붙임. S 의 s.env 와 같은 값이어야 한다(공정 비교).")
        foreach ($k in $missing) { if ($example.ContainsKey($k)) { $add += "$k=$($example[$k])" } }
        [IO.File]::AppendAllText((Join-Path $script:RepoRoot $EnvFile), (($add -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
        Warn "$EnvFile 에 store 키 $($missing.Count)개가 없어 예시값을 덧붙였다: $($missing -join ', '). OHT_DIST_KAFKA_BOOTSTRAP 이 S IP 인지 확인."
        $cfg = Read-EnvFile $EnvFile
    }
    $kafkaBootstrap = $cfg['OHT_DIST_KAFKA_BOOTSTRAP']
    if (-not $kafkaBootstrap -or $kafkaBootstrap -match '^(kafka|localhost|127\.0\.0\.1)(:|$)') {
        Abort "$EnvFile 의 OHT_DIST_KAFKA_BOOTSTRAP='$kafkaBootstrap' 은 S PC 가 아니다. <S IP>:19692 로 고친다('서버 켜기 (store 없이)' 가 출력한 값)."
    }
    $kHost, $kPort = $kafkaBootstrap -split ':', 2
    if (-not $kPort) { $kPort = '19692' }
    if (-not (Test-Tcp $kHost ([int]$kPort) 5000)) {
        Abort "S 의 Kafka $kHost`:$kPort 에 안 닿는다. S 에서 '서버 켜기 (store 없이)' 가 먼저 떠 있어야 하고, S 방화벽에서 $kPort 를 이 PC IP 에 열었는지 확인. DB 는 떠 있으니 S 가 뜬 뒤 이 런처를 다시 실행."
    }
    Ok "S Kafka $kHost`:$kPort 연결됨"
    if ($bootstrap2) {
        if ($bootstrap2 -match '^(kafka|localhost|127\.0\.0\.1)(:|$)') { Abort "$EnvFile 의 OHT_DIST_KAFKA_BOOTSTRAP_2='$bootstrap2' 은 S2 PC 가 아니다. <S2 IP>:19692 로 고친다(비우면 store 하나)." }
        $k2Host, $k2Port = $bootstrap2 -split ':', 2
        if (-not $k2Port) { $k2Port = '19692' }
        if ("$k2Host`:$k2Port" -eq "$kHost`:$kPort") { Abort "OHT_DIST_KAFKA_BOOTSTRAP_2 가 OHT_DIST_KAFKA_BOOTSTRAP 과 같다($bootstrap2). 두 store 가 같은 샤드를 나눠 읽게 된다 — S2 주소로 고치거나 비운다." }
        if (-not (Test-Tcp $k2Host ([int]$k2Port) 5000)) { Abort "S2 의 Kafka $k2Host`:$k2Port 에 안 닿는다. S2 에서 '서버 켜기 (LB 없이 · S2)' 가 먼저 떠 있어야 하고, S2 방화벽에서 $k2Port 를 이 PC IP 에 열었는지 확인." }
        Ok "S2 Kafka $k2Host`:$k2Port 연결됨 → store-2 도 띄운다(배치 C′)"
        # 메모리: store 둘이 같은 한도를 쓴다. Docker VM 메모리의 70% 를 넘으면 경고(ClickHouse 몫 약 4 GiB 가정).
        $lim = "$($cfg['OHT_DIST_STORE_MEM_LIMIT'])"
        $limMiB = if ($lim -match '^(\d+)m$') { [int]$Matches[1] } elseif ($lim -match '^(\d+)g$') { [int]$Matches[1] * 1024 } else { 768 }
        $vmBytes = [long]"$(docker info --format '{{.MemTotal}}' 2>$null)"
        if ($vmBytes -gt 0) {
            $need = 2 * $limMiB + 4096
            if ($need -gt 0.7 * ($vmBytes / 1MB)) { Warn ("store ×2 한도 {0} MiB + ClickHouse 약 4 GiB = {1} MiB 가 Docker VM 메모리({2:N0} MiB)의 70% 를 넘는다. .wslconfig memory 를 올리거나 OHT_DIST_STORE_MEM_LIMIT 을 낮춘다." -f ($limMiB * 2), $need, ($vmBytes / 1MB)) }
            else { Ok ("메모리 예산: store ×2 {0} MiB + ClickHouse ≈ {1} MiB / VM {2:N0} MiB" -f ($limMiB * 2), $need, ($vmBytes / 1MB)) }
        }
    }
    # 이미지
    if ($Rust) {
        $storeImg = if ($cfg['OHT_DIST_RUST_STORE_IMAGE']) { $cfg['OHT_DIST_RUST_STORE_IMAGE'] } else { 'oht-store-rs:local' }
        docker image inspect $storeImg *> $null
        if ($LASTEXITCODE -ne 0) { Abort "Rust store 이미지 없음: $storeImg — S 에서 'Rust 이미지 만들기.cmd -Save' 한 tar 를 이 PC 에 '이미지 넣기.cmd' 로, 또는 이 PC 에서 'Rust 이미지 만들기.cmd'(인터넷 필요)" }
        Ok "Rust store 이미지 있음: $storeImg"
    } elseif (-not $Build) {
        $storeImg = if ($cfg['OHT_DIST_BACKEND_IMAGE']) { $cfg['OHT_DIST_BACKEND_IMAGE'] } else { 'oht-dist-backend:local' }
        docker image inspect $storeImg *> $null
        if ($LASTEXITCODE -ne 0) { Abort "Java store 이미지 없음: $storeImg — 이 PC 에서 'DB+store 켜기.cmd -Build'(인터넷 필요) 또는 S 의 docker save tar 를 '이미지 넣기.cmd' 로" }
        Ok "Java store 이미지 있음: $storeImg"
    }
    # 다른 구현이 떠 있으면 먼저 내린다(소비자 그룹 재배정 · 상태 파일이 섞이지 않게)
    $runningStore = "$(docker ps --filter "label=com.docker.compose.project=$StoreProject" --filter 'label=com.docker.compose.service=store' --format '{{.Image}}')"
    if ($runningStore -and (($runningStore -like '*-rs:*') -ne $Rust)) {
        Abort "지금 떠 있는 store 는 $(if ($runningStore -like '*-rs:*') { 'rust' } else { 'java' }) 구현($runningStore)이다. $impl 로 바꾸려면 먼저 내린다: bench\kit\DB+store 켜기.cmd -Down (DB 도 함께 내려간다 · 볼륨 유지)"
    }
    docker compose @storeCompose config --quiet
    if ($LASTEXITCODE -ne 0) { Abort "store compose 설정 검사 실패 — $EnvFile 확인" }
    if ($Build -and -not $Rust) {
        docker compose @storeCompose build store
        if ($LASTEXITCODE -ne 0) { Abort "store 이미지 빌드 실패" }
    }
    if (-not (Invoke-ComposeUpRetry -ComposeArgs $storeCompose -Containers $storeContainers -Tries 12)) {
        Abort "store up 이 계속 실패 — docker compose -p $StoreProject logs store$(if ($bootstrap2) { ' store-2' })"
    }
    [IO.File]::WriteAllText($layoutPath, "$layout`n", (New-Object Text.UTF8Encoding $false))
    if ($bootstrap2) { Warn "store-2 를 이 PC 에 띄웠다(배치 C′ v0.2 모양 · D 에 store ×2). 결정 0038 v0.3 은 S2 가 자기 store 를 띄우므로 S2 가 '서버 켜기 (LB 없이 · S2)'(store 포함)로 떠 있으면 두 store 가 S2 샤드를 나눠 읽는다 — 그 경우 여기서 'DB+store 켜기.cmd -Down'." }
    $img = "$(docker ps --filter "label=com.docker.compose.project=$StoreProject" --filter 'label=com.docker.compose.service=store' --format '{{.Image}}')"
    if ($Rust -and $img -notlike '*-rs:*') { Abort "store 이미지가 Rust 가 아니다: $img" }
    if (-not $Rust -and $img -like '*-rs:*') { Abort "store 이미지가 Rust 다($img). Java 실험이면 -Down 뒤 다시" }
    Ok "store 이미지 $img"
    # readiness(컨테이너 → Kafka(S) · ClickHouse(oht-db)). Rust 이미지에 curl 이 없어 같은 oht-db-net 의 clickhouse(wget 있음)에서 서비스 이름으로 찌른다.
    $ready = ''
    for ($i = 0; $i -lt 36; $i++) {
        $ready = (docker compose @compose exec -T clickhouse wget -qO- --timeout=5 'http://store:8080/actuator/health/readiness' 2>$null) -join ''
        if ($ready -match '"status":"UP"\s*}\s*$') { break }
        Start-Sleep -Seconds 5
    }
    if ($ready -notmatch '"status":"UP"\s*}\s*$') { Abort "store readiness 가 UP 이 아니다($ready). docker compose -p $StoreProject logs store — Kafka 광고 주소(S 의 OHT_DIST_KAFKA_ADVERTISED_HOST)가 $kHost 인지, S 방화벽 $kPort 를 확인." }
    Ok "store readiness UP (컨테이너 → S Kafka · oht-db)"
    if ($bootstrap2) {
        $img2 = "$(docker ps --filter "label=com.docker.compose.project=$StoreProject" --filter 'label=com.docker.compose.service=store-2' --format '{{.Image}}')"
        if (-not $img2) { Abort "store-2 컨테이너가 없다 — docker compose -p $StoreProject ps" }
        if ($Rust -and $img2 -notlike '*-rs:*') { Abort "store-2 이미지가 Rust 가 아니다: $img2" }
        Ok "store-2 이미지 $img2"
        $ready2 = ''
        for ($i = 0; $i -lt 36; $i++) {
            $ready2 = (docker compose @compose exec -T clickhouse wget -qO- --timeout=5 'http://store-2:8080/actuator/health/readiness' 2>$null) -join ''
            if ($ready2 -match '"status":"UP"\s*}\s*$') { break }
            Start-Sleep -Seconds 5
        }
        if ($ready2 -notmatch '"status":"UP"\s*}\s*$') { Abort "store-2 readiness 가 UP 이 아니다($ready2). docker compose -p $StoreProject logs store-2 — S2 의 OHT_DIST_KAFKA_ADVERTISED_HOST 가 $k2Host 인지, S2 방화벽 $k2Port 를 확인." }
        Ok "store-2 readiness UP (컨테이너 → S2 Kafka · oht-db)"
    }
} else {
    [IO.File]::WriteAllText($layoutPath, "$layout`n", (New-Object Text.UTF8Encoding $false))
    # 배치 C′(결정 0038 v0.3): 이 PC 는 ClickHouse 만. 예전 배치 B · v0.2 의 store(-2) 가 남아 있으면 S 의 store 와 같은 소비 그룹이라 파티션을 나눠 읽는다.
    $leftStore = @(docker ps --filter "label=com.docker.compose.project=$StoreProject" --filter 'label=com.docker.compose.service=store' --format '{{.Names}}') +
                 @(docker ps --filter "label=com.docker.compose.project=$StoreProject" --filter 'label=com.docker.compose.service=store-2' --format '{{.Names}}')
    $leftStore = @($leftStore | Where-Object { $_ })
    if ($leftStore.Count -gt 0) { Warn "이 PC 에 store 가 떠 있다: $($leftStore -join ', '). 배치 C′(결정 0038 v0.3)는 store 를 S1 · S2 가 띄우므로 D 의 store 는 S 의 store 와 소비 그룹(oht-store-v1)을 나눠 읽게 된다 → bench\kit\DB+store 켜기.cmd -Down (DB 도 내려가니 그 뒤 DB 켜기.cmd). 배치 B 면 정상." }
    else { Ok "이 PC 에 store 없음(배치 C′ v0.3: store 는 S1 · S2 에)" }
}

# ---- 관측 에이전트(D→O) ------------------------------------------------------------
if ($NoObs) {
    Info "관측 에이전트 생략(-NoObs)"
} else {
    Step "관측 에이전트($obsProject, host=$ObsLabel)"
    $obsRes = Test-ResourceImages
    $S = Load-Settings
    if ($OIp) { $S.oIp = $OIp; Save-Settings $S }
    $lines = @(
        "# ops814-d-up 이 만든 DB 관측 에이전트 env (infra/compose.obs-agent.yml 용)",
        "OHT_OBS_REMOTE_URL=http://$($S.oIp):9090/api/v1/write",
        "OHT_OBS_HOST_LABEL=$ObsLabel",
        "OHT_OBS_AGENT_USER=agent",
        "OHT_OBS_SECRETS_DIR=$(Fwd (Get-ObsSecretsDir))",
        "OHT_OBS_TARGETS=$(if ($Store -and $bootstrap2) { 'dist-d-store2' } elseif ($Store) { 'dist-d-store' } else { 'dist-d' })",
        "OHT_OBS_RESOURCES=$(if ($obsRes) { 'on' } else { 'off' })",
        "OHT_OBS_PIPELINE_NETWORK=$net"
    )
    [IO.File]::WriteAllText($obsEnv, (($lines -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
    if ($obsRes) { $obsCompose = $obsComposeAll }
    $out = docker compose @obsCompose up -d 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) {
        Warn "관측 에이전트 up 실패(DB 는 떠 있음): $($out | Select-Object -Last 2)"
    } else {
        # 수집 간격이 15초라 첫 긁기까지 기다린다. O 가 아직 없어도 대상 쪽 확인은 된다.
        $scraped = $false
        for ($i = 0; $i -lt 8 -and -not $scraped; $i++) {
            Start-Sleep -Seconds 5
            $targets = (docker compose @obsCompose exec -T agent wget -qO- 'http://127.0.0.1:9090/api/v1/targets?state=active' 2>$null) -join ''
            $scraped = $targets -match '"health":"up"'
        }
        if ($scraped) { Ok "ClickHouse 지표(:9363)$(if ($Store) { ' · store 지표(store:8080)' }) 수집 중" } else { Warn "ClickHouse 지표를 아직 못 긁음 — docker compose -p $obsProject logs agent" }
        if ($Store -and $targets -match '"health":"down"') { Warn "못 긁는 대상이 있다(store:8080?) — docker compose -p $obsProject logs agent" }
        if (Test-Tcp $S.oIp 9090) {
            $seen = $false
            for ($i = 0; $i -lt 15 -and -not $seen; $i++) {
                $r = Invoke-PromQuery $S.oIp "count(up{host='$ObsLabel'})"
                $seen = ($r -and $r.Count -gt 0)
                if (-not $seen) { Start-Sleep -Seconds 10 }
            }
            if ($seen) { Ok "O($($S.oIp)) 에 host=$ObsLabel 보임" } else { Warn "O 에 host=$ObsLabel 이 아직 안 보임 — O 의 비밀번호(secrets) 확인. docker compose -p $obsProject logs agent" }
        } else {
            Warn "O($($S.oIp):9090) 에 안 닿음. 에이전트는 최대 4시간 쌓아 두고 다시 보낸다. 주소가 틀리면 -OIp 로 다시 실행."
        }
    }
}

$S = Load-Settings
Write-Host ""
Write-Host "  S 의 s.env   OHT_DIST_CLICKHOUSE_URL=$base" -ForegroundColor Cyan
Write-Host "               OHT_CLICKHOUSE_USER=$dbUser (비밀번호도 $EnvFile 와 같게)" -ForegroundColor Cyan
Write-Host "  S 에서 확인  python bench/dist/check_links.py --role app --env infra/dist/s.env" -ForegroundColor Cyan
if ($bind -ne '127.0.0.1') {
    Write-Host "  방화벽       관리자 PowerShell(이 도구는 안 바꾼다. S IP 가 다르면 고친다):" -ForegroundColor Cyan
    Write-Host "               New-NetFirewallRule -DisplayName `"OHT dist clickhouse`" -Direction Inbound -Protocol TCP -LocalPort $port -RemoteAddress $($S.sIp) -Action Allow" -ForegroundColor Cyan
}
if ($Store) {
    Write-Host "  $(if ($bootstrap2) { '배치 C′ v0.2' } else { '배치 B ' })      store($impl) 는 이 PC: Kafka $kafkaBootstrap(S$(if ($bootstrap2) { '1' })) → store → oht-db$(if ($bootstrap2) { " · Kafka $bootstrap2(S2) → store-2 → oht-db" }). S 에서는 $(if ($bootstrap2) { "'서버 켜기 (LB 없이 · S1/S2)' 에 -NoStore 를 더해(store 없이) 띄운다 — 결정 0038 v0.3(S 에 store)이면 이 PC 의 store 는 내린다" } else { "'서버 켜기 (store 없이)' 로 띄운다" })." -ForegroundColor Cyan
    Write-Host "               상태 docker compose -p $StoreProject ps · 로그 docker compose -p $StoreProject logs -f store" -ForegroundColor Cyan
    Write-Host "  내리기       bench\kit\DB+store 켜기$(if ($Rust) { ' (Rust)' }).cmd -Down   (store → DB 순. down -v 는 쓰지 않는다)" -ForegroundColor Cyan
} else {
    Write-Host "  내리기       bench\kit\DB 켜기.cmd -Down   (down -v 는 쓰지 않는다)" -ForegroundColor Cyan
}
Exit-Launcher 0
