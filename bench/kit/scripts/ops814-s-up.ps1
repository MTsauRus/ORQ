# OPS-814 서버(S) 원클릭 — DB 가 다른 PC 인 4대 구성. compose.dist.yml(변경 없음)을 --profile app --profile kafka 로 띄운다. 더블클릭: bench\kit\서버 켜기.cmd
#   bench\kit\scripts\ops814-s-up.ps1                 띄우고 검사 + 관측 에이전트 2개(S→O)
#   bench\kit\scripts\ops814-s-up.ps1 -Build          backend · LB 이미지를 다시 빌드하고 띄운다
#   bench\kit\scripts\ops814-s-up.ps1 -Down           내리기(관측 에이전트 → 서버. volume 유지, DB PC 는 건드리지 않음)
#   bench\kit\scripts\ops814-s-up.ps1 -Status         상태만
#   bench\kit\scripts\ops814-s-up.ps1 -NoObs          관측 에이전트 없이
#   bench\kit\scripts\ops814-s-up.ps1 -OIp 192.168.0.6   관측기 주소를 바꿔 저장
#   bench\kit\scripts\ops814-s-up.ps1 -Rust           QA-916: ingest · store 를 Rust 이미지(SRV-214)로. overlay infra/compose.dist.rust.yml 을 겹친다.
#                                                      더블클릭: bench\kit\서버 켜기 (Rust).cmd. 이미지는 Rust 이미지 만들기.cmd 로 먼저 만든다.
#   bench\kit\scripts\ops814-s-up.ps1 -NoFairCheck    s.env 의 공정 비교 키(힙 · 컨테이너 한도 · 상한 · 소비자) 자동 보충을 끈다
#   bench\kit\scripts\ops814-s-up.ps1 -NoLb [-Api]    OPS-817 배치 C′(결정 0038): LB 는 발생기 G 에. 이 PC 는 ingest(LAN 18080 공개) · Kafka 샤드만(-NoStore 함의),
#                                                      -Api 면 조회 api 도 18081 로 공개(S1 한 곳). overlay split-s.yml + split-s2.yml. 더블클릭: 서버 켜기 (LB 없이 · S1/S2).cmd
#   bench\kit\scripts\ops814-s-up.ps1 -NoStore        결정 0034 배치 B: store 를 띄우지 않는다(D 가 DB 옆에 띄움). overlay infra/compose.dist.split-s.yml.
#                                                      Kafka HOST 리스너를 LAN 에 연다(s.env 의 OHT_DIST_KAFKA_BIND_IP · ADVERTISED_HOST 가 127.0.0.1 이면 LB 바인드 IP 로 고침).
#                                                      더블클릭: bench\kit\서버 켜기 (store 없이).cmd · 서버 켜기 (Rust, store 없이).cmd
#   bench\kit\scripts\ops814-s-up.ps1 -ClusterNode 1 -Api | -ClusterNode 2 -Api -ObsLabel dist-app-2
#                                                      BUF-312 · BUF-313: Kafka 클러스터(브로커 2 + 컨트롤러 3, 3번은 LB PC). 이 PC 는 ingest(LAN 18080) · Kafka 브로커 ·
#                                                      store · api(OPS-821: S1 · S2 둘 다 18081, LB api_pool 두 대). Rust · -NoLb 함의, store 는 이 PC. overlay split-s2 + rust + kafka-cluster,
#                                                      env 는 s.env 뒤에 세 PC 공용 infra/dist/cluster/kafka-cluster.env 를 겹친다(공용 값이 이긴다 — s.env 공유 불필요).
#                                                      노드 번호 · 상대 IP 는 공용 파일의 세 IP 로 s.env 에 적는다. 샤드가 떠 있으면 lag 를 보여 주고 물은 뒤 내린다.
#                                                      더블클릭: bench\kit\서버 켜기 (Rust, 클러스터 · S1).cmd · (… S2).cmd. LB PC 는 Kafka 컨트롤러 켜기 (LB PC).cmd 를 먼저.
#   bench\kit\scripts\ops814-s-up.ps1 -Shard -Api | -Shard -Api -ObsLabel dist-app-2
#                                                      OPS-817 후속(2026-11-11): Kafka 샤드(S 마다 1브로커 · 복제 1 · 파티션 24)로 띄운다.
#                                                      이 PC 는 ingest(LAN 18080) · Kafka 샤드 · store · api(18081) — 클러스터와 같은 서비스에서 Kafka 만 샤드.
#                                                      Rust · -NoLb 함의, store 는 이 PC(결정 0038 v0.3). overlay split-s2 + rust(kafka-cluster.yml · 공용 env 없음).
#                                                      클러스터가 떠 있으면 lag 를 보여 주고 물은 뒤 내린다(클러스터 볼륨 유지). 더블클릭: 서버 켜기 (Rust, 샤드 · S1).cmd · (… S2).cmd
# 1. s.env 없으면 예시로 만듦(LAN IP 채움)  2. DB 주소가 clickhouse(같은 PC)면 중단 — 서버 안 DB 로 조용히 저장되는 것을 막는다
# 3. 이 PC 의 기존 DB 컨테이너는 물어보고 멈춤(데이터 유지)  4. DB PC 연결 · 계정 확인 후 up  5. store · api readiness 로 컨테이너→DB 확인
# 6. 관측 에이전트: dist-s(host=dist-app) + dist-q(host=dist-q). split 은 없는 clickhouse 를 긁어 DB 구간이 "주의"로 뜬다. 방화벽은 바꾸지 않는다.
# 7. 어느 구현으로 띄웠는지(java · rust)를 data\scratch\QA-915\kit\ops814-s-impl.txt 에, 배치(full · nostore)를 ops814-s-layout.txt 에 남겨
#    -Down · -Status 가 같은 overlay 로 동작한다.
[CmdletBinding()]
param(
    [switch]$Down, [switch]$Status, [switch]$NoObs, [switch]$Build, [switch]$StopOldDb, [switch]$Rust, [switch]$NoFairCheck, [switch]$NoStore,
    # OPS-817 배치 C′(결정 0038): -NoLb = LB 는 G 에 있고 이 PC 는 ingest · Kafka 샤드만(store 도 D → -NoStore 함의). -Api = 조회 api 도 이 PC 에
    # (샤드 배치는 S1 만, Kafka 클러스터는 S1 · S2 둘 다 — OPS-821).
    [switch]$NoLb, [switch]$Api,
    # BUF-312 · BUF-313: Kafka 클러스터의 이 PC 노드 번호(1 = S1, 2 = S2). 0 = 클러스터 아님(예전 배치).
    [ValidateSet(0, 1, 2)][int]$ClusterNode = 0, [string]$ClusterEnv = 'infra/dist/cluster/kafka-cluster.env',
    # OPS-817 후속: Kafka 샤드(1브로커) + store 이 PC. 클러스터(-ClusterNode)와 같이 쓰지 않는다.
    [switch]$Shard,
    [string]$OIp, [string]$EnvFile = 'infra/dist/s.env', [string]$Project = 'oht-dist', [string]$ObsPrefix = 'oht-obs-agent', [string]$ObsLabel = 'dist-app'
)
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
if (-not $Status) { Enter-SingleInstance 'server' }

# QA-916: 띄울 때 적어 둔 구현(java · rust). -Down · -Status 에 -Rust 를 안 붙여도 마지막으로 띄운 overlay 를 쓴다.
$implPath = Join-Path $script:KitStateDir 'ops814-s-impl.txt'
if (($Down -or $Status) -and -not $Rust -and (Test-Path $implPath)) {
    if ("$(Get-Content $implPath -TotalCount 1)".Trim() -eq 'rust') { $Rust = $true }
}
# 결정 0034: 배치(full = S 에 store, nostore = store 는 D). -Down · -Status 는 마지막으로 띄운 배치를 따른다.
$layoutPath = Join-Path $script:KitStateDir 'ops814-s-layout.txt'
if (($Down -or $Status) -and -not $NoStore -and -not $NoLb -and (Test-Path $layoutPath)) {
    $prevLayout = "$(Get-Content $layoutPath -TotalCount 1)".Trim()
    if ($prevLayout -eq 'nostore') { $NoStore = $true }
    if ($prevLayout -like 'nolb*') { $NoLb = $true; $NoStore = $true }
    if ($prevLayout -eq 'nolb-api') { $Api = $true }
}
# BUF-313: 클러스터로 띄웠으면(cluster1-api · cluster2) -Down · -Status 도 같은 노드 · overlay 로.
if (($Down -or $Status) -and $ClusterNode -eq 0 -and (Test-Path $layoutPath)) {
    $prevLayout = "$(Get-Content $layoutPath -TotalCount 1)".Trim()
    if ($prevLayout -match '^cluster([12])') { $ClusterNode = [int]$Matches[1]; if ($prevLayout -like '*-api') { $Api = $true } }
}
# OPS-817 후속: 샤드 + store 로 띄웠으면(shard · shard-api) -Down · -Status 도 같은 overlay 로.
if (($Down -or $Status) -and -not $Shard -and $ClusterNode -eq 0 -and (Test-Path $layoutPath)) {
    $prevLayout = "$(Get-Content $layoutPath -TotalCount 1)".Trim()
    if ($prevLayout -match '^shard') { $Shard = $true; if ($prevLayout -like '*-api') { $Api = $true } }
}
if ($ClusterNode -and $Shard) { Abort "-ClusterNode 와 -Shard 는 같이 쓰지 않는다(클러스터 cmd 와 샤드 cmd 중 하나)" }
if ($ClusterNode) { $Rust = $true; $NoLb = $true; $NoStore = $false }   # 클러스터: Rust 만 · LB 는 LB PC · store 는 이 PC
elseif ($Shard) { $Rust = $true; $NoLb = $true; $NoStore = $false }    # 샤드: 클러스터와 같은 서비스(store 이 PC)에서 Kafka 만 1브로커 샤드
elseif ($NoLb) { $NoStore = $true }      # 배치 C′ 는 배치 B(store 는 D) 위에 LB 만 G 로 옮긴 것
$impl = if ($Rust) { 'rust' } else { 'java' }
$layout = if ($ClusterNode) { "cluster$ClusterNode$(if ($Api) { '-api' })" } elseif ($Shard) { "shard$(if ($Api) { '-api' })" } elseif ($NoLb) { $(if ($Api) { 'nolb-api' } else { 'nolb' }) } elseif ($NoStore) { 'nostore' } else { 'full' }
$compose = @('--env-file', $EnvFile)
if ($ClusterNode) { $compose += @('--env-file', $ClusterEnv) }          # 뒤 파일이 이긴다 — 세 PC 공용 값
$compose += @('-p', $Project, '-f', 'infra/compose.dist.yml')
if ($NoStore) { $compose += @('-f', 'infra/compose.dist.split-s.yml') }
if ($NoLb) { $compose += @('-f', 'infra/compose.dist.split-s2.yml') }
if ($Rust) { $compose += @('-f', 'infra/compose.dist.rust.yml') }
if ($ClusterNode) { $compose += @('-f', 'infra/compose.dist.kafka-cluster.yml') }
$compose += @('--profile', 'app', '--profile', 'kafka')
if ($NoLb -and $Api) { $compose += @('--profile', 'api-on-this-s') }
# 이 PC 에서 떠야 하는 워커. store 는 배치 B 부터 D 에 있다(클러스터는 이 PC). DB 를 읽는 컨테이너(readiness 로 DB 연결을 확인할 대상).
$localWorkers = if ($NoStore) { @('ingest-1') } else { @('ingest-1', 'store') }
$dbClients = @(); if (-not $NoStore) { $dbClients += 'store' }; if ($Api -or -not $NoLb) { $dbClients += 'api' }
$rustImages = @('oht-ingest-rs:local', 'oht-store-rs:local')
# QA-916 공정 비교: Java · Rust 양쪽이 같은 s.env 값을 받아야 하는 키. 없으면 예시 파일의 값을 덧붙인다(-NoFairCheck 로 끔).
$fairKeys = @('OHT_DIST_INGEST_JAVA_OPTS', 'OHT_DIST_INGEST_MEM_LIMIT', 'OHT_DIST_INGEST_MAX_REQUESTS', 'OHT_DIST_INGEST_MAX_INFLIGHT_BYTES',
              'OHT_DIST_STORE_JAVA_OPTS', 'OHT_DIST_STORE_MEM_LIMIT', 'OHT_DIST_STORE_CONCURRENCY', 'OHT_DIST_STORE_MAX_POLL_RECORDS',
              'OHT_DIST_STORE_FETCH_MIN_SIZE', 'OHT_DIST_STORE_FETCH_MAX_WAIT', 'OHT_DIST_KAFKA_HEAP', 'OHT_LIVE_ENABLED')
# QA-916: 자원 수집(노트북 · 컨테이너)은 PC 하나에 한 번만 — 첫 에이전트(dist-s)가 맡는다.
$agents = @(
    # 샤드 + store 는 클러스터와 긁을 서비스가 같다(ingest-1 · store · api, Kafka 는 dist-q 의 kafka-exporter) — 같은 대상 묶음을 쓴다.
    [pscustomobject]@{ Project = $ObsPrefix; Targets = $(if ($ClusterNode -or $Shard) { $(if ($Api) { 'dist-sc-api' } else { 'dist-sc' }) } elseif ($NoLb) { $(if ($Api) { 'dist-s2-api' } else { 'dist-s2' }) } elseif ($NoStore) { 'dist-s-nostore' } else { 'dist-s' }); Label = $ObsLabel; Resources = $true },
    [pscustomobject]@{ Project = "$ObsPrefix-q"; Targets = 'dist-q'; Label = ($ObsLabel -replace 'app', 'q'); Resources = $false }
)
function Get-AgentEnvPath($a) { return (Join-Path $script:KitStateDir "$($a.Project).env") }
function Get-AgentCompose($a) {
    $c = @('--env-file', (Get-AgentEnvPath $a), '-p', $a.Project, '-f', 'infra/compose.obs-agent.yml')
    if ($a.Resources) { $c += @('--profile', 'resources') }
    return $c
}

Step "서버(S) $(if ($Down) { '내리기' } elseif ($Status) { '상태' } else { '띄우기' }) — 구현 $impl$(if ($Rust) { ' (overlay infra/compose.dist.rust.yml)' })$(if ($ClusterNode) { " · Kafka 클러스터 S$ClusterNode(브로커 $ClusterNode · store$(if ($Api) { ' · api' }) 이 PC, 공용 값 $ClusterEnv)" } elseif ($Shard) { " · Kafka 샤드(1브로커 · 복제 1 · 파티션 24) + store$(if ($Api) { ' · api' }) 이 PC (overlay split-s2.yml, 클러스터 overlay 없음)" } elseif ($NoLb) { " · 배치 C′: LB 는 G · store 는 D · 이 PC 는 ingest(LAN 공개) · Kafka 샤드$(if ($Api) { ' + api' })(overlay split-s.yml + split-s2.yml)" } elseif ($NoStore) { ' · 배치 B: store 없음(D 에 있음, overlay infra/compose.dist.split-s.yml)' })"
if (-not (Test-Path $EnvFile)) {
    if ($Down -or $Status) { Abort "$EnvFile 없음 — 먼저 한 번 켜서 만든다" }
    $text = [IO.File]::ReadAllText((Join-Path $script:RepoRoot 'infra/dist/examples/4pc-server.env.example'))
    $lan = Get-LanIp
    if (-not $lan) { Abort "192.168.x.x 주소가 없다 — 팀 공유기에 연결됐는지 확인" }
    $text = $text -replace '(?m)^OHT_LB_BIND_IP=.*$', "OHT_LB_BIND_IP=$($lan.IPAddress)"
    [IO.File]::WriteAllText((Join-Path $script:RepoRoot $EnvFile), $text, (New-Object Text.UTF8Encoding $false))
    Info "$EnvFile 를 만들었다(바인드 $($lan.IPAddress))"
}
$cfg = Read-EnvFile $EnvFile
# ---- QA-916 공정 비교 키 보충(띄울 때만) ---------------------------------------------
if (-not ($Down -or $Status -or $NoFairCheck)) {
    $missing = @($fairKeys | Where-Object { -not $cfg.ContainsKey($_) })
    if ($missing.Count -gt 0) {
        $example = Read-EnvFile (Join-Path $script:RepoRoot 'infra/dist/examples/4pc-server.env.example')
        $add = @("", "# QA-916 공정 비교(Java · Rust 같은 값) — ops814-s-up 이 $(Get-Date -Format 'yyyy-MM-dd HH:mm') 에 예시값으로 덧붙임. 값은 바꿔도 되지만 지우면 다시 붙는다(-NoFairCheck 로 끔).")
        foreach ($k in $missing) { if ($example.ContainsKey($k)) { $add += "$k=$($example[$k])" } }
        [IO.File]::AppendAllText((Join-Path $script:RepoRoot $EnvFile), (($add -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
        Warn "$EnvFile 에 공정 비교 키 $($missing.Count)개가 없어 예시값을 덧붙였다: $($missing -join ', ')"
        $cfg = Read-EnvFile $EnvFile
    } else { Ok "공정 비교 키 $($fairKeys.Count)개 있음(힙 $($cfg['OHT_DIST_INGEST_JAVA_OPTS']) · ingest $($cfg['OHT_DIST_INGEST_MEM_LIMIT']) · store $($cfg['OHT_DIST_STORE_MEM_LIMIT']) · 소비자 $($cfg['OHT_DIST_STORE_CONCURRENCY']))" }
}
$dbUrl = $cfg['OHT_DIST_CLICKHOUSE_URL']
$bind = if ($cfg['OHT_LB_BIND_IP']) { $cfg['OHT_LB_BIND_IP'] } else { '127.0.0.1' }
$lbPort = if ($cfg['OHT_LB_PORT']) { $cfg['OHT_LB_PORT'] } else { '18600' }
$kafkaPort = if ($cfg['OHT_DIST_KAFKA_HOST_PORT']) { $cfg['OHT_DIST_KAFKA_HOST_PORT'] } else { '19692' }
# ---- 결정 0034 배치 B: D 의 store 가 붙을 Kafka HOST 리스너를 LAN 에 연다(띄울 때만) --------------------
if ($NoStore -and -not ($Down -or $Status)) {
    $kafkaFix = @()
    foreach ($k in 'OHT_DIST_KAFKA_BIND_IP', 'OHT_DIST_KAFKA_ADVERTISED_HOST') {
        $v = $cfg[$k]
        if (-not $v -or $v -eq '127.0.0.1') { $kafkaFix += $k }
        elseif ($v -ne $bind) { Abort "$EnvFile 의 $k=$v 가 LB 바인드 IP($bind)와 다르다. 배치 B 에서는 둘 다 이 PC LAN IP 여야 D 의 store 가 붙는다." }
    }
    if ($kafkaFix.Count -gt 0) {
        $text = [IO.File]::ReadAllText((Join-Path $script:RepoRoot $EnvFile))
        foreach ($k in $kafkaFix) {
            if ($text -match "(?m)^$k=") { $text = $text -replace "(?m)^$k=.*$", "$k=$bind" }
            else { $text = $text.TrimEnd("`r", "`n") + "`n$k=$bind`n" }
        }
        [IO.File]::WriteAllText((Join-Path $script:RepoRoot $EnvFile), $text, (New-Object Text.UTF8Encoding $false))
        Warn "$EnvFile 의 $($kafkaFix -join ' · ') 를 $bind 로 고쳤다(배치 B: D 의 store 가 이 PC Kafka $bind`:$kafkaPort 에 붙는다). 배치 A 로 돌아가면 127.0.0.1 로."
        $cfg = Read-EnvFile $EnvFile
    } else { Ok "Kafka HOST 리스너 $bind`:$kafkaPort (D 의 store 용)" }
}
# ---- OPS-817 배치 C′: ingest(· api) 를 LAN 에 공개 — 바인드 IP 가 비거나 127.0.0.1 이면 LB 바인드 IP(이 PC LAN IP)로 --------------------
$ingestPort = if ($cfg['OHT_DIST_INGEST_HOST_PORT']) { $cfg['OHT_DIST_INGEST_HOST_PORT'] } else { '18080' }
$apiPort = if ($cfg['OHT_DIST_API_HOST_PORT']) { $cfg['OHT_DIST_API_HOST_PORT'] } else { '18081' }
if ($NoLb -and -not ($Down -or $Status)) {
    $bindFix = @()
    $bindKeys = @('OHT_DIST_INGEST_BIND_IP'); if ($Api) { $bindKeys += 'OHT_DIST_API_BIND_IP' }
    foreach ($k in $bindKeys) {
        $v = $cfg[$k]
        if (-not $v -or $v -eq '127.0.0.1') { $bindFix += $k }
        elseif ($v -eq '0.0.0.0') { Abort "$EnvFile 의 $k=0.0.0.0 금지(로그 원문이 흐른다). 이 PC LAN IP 를 적는다." }
        elseif ($v -ne $bind) { Abort "$EnvFile 의 $k=$v 가 LB 바인드 IP($bind)와 다르다. 배치 C′ 에서는 이 PC LAN IP 여야 G 의 LB 가 붙는다." }
    }
    if ($bindFix.Count -gt 0) {
        $text = [IO.File]::ReadAllText((Join-Path $script:RepoRoot $EnvFile))
        foreach ($k in $bindFix) {
            if ($text -match "(?m)^$k=") { $text = $text -replace "(?m)^$k=.*$", "$k=$bind" }
            else { $text = $text.TrimEnd("`r", "`n") + "`n$k=$bind`n" }
        }
        [IO.File]::WriteAllText((Join-Path $script:RepoRoot $EnvFile), $text, (New-Object Text.UTF8Encoding $false))
        Warn "$EnvFile 의 $($bindFix -join ' · ') 를 $bind 로 고쳤다(배치 C′: G 의 LB 가 이 PC $bind`:$ingestPort 로 붙는다)."
        $cfg = Read-EnvFile $EnvFile
    } else { Ok "ingest 공개 $bind`:$ingestPort$(if ($Api) { " · api 공개 $bind`:$apiPort" }) (G 의 LB 용)" }
}
# ---- BUF-313 Kafka 클러스터: 공용 파일의 세 IP 로 이 PC 노드 키를 s.env 에 적고, 공용 값을 $cfg 에 겹친다 --------------------
$clusterIps = @{}
if ($ClusterNode) {
    if (-not (Test-Path $ClusterEnv)) { Abort "$ClusterEnv 없음 — LJT_BUF-313 이 들어간 dev 를 받는다(git pull)" }
    $cl = Read-EnvFile $ClusterEnv
    $clusterIps = @{ 1 = $cl['OHT_KAFKA_S1_IP']; 2 = $cl['OHT_KAFKA_S2_IP']; 3 = $cl['OHT_KAFKA_CONTROLLER_BIND_IP'] }
    foreach ($n in 1, 2, 3) { if (-not $clusterIps[$n]) { Abort "$ClusterEnv 에 세 PC IP(OHT_KAFKA_S1_IP · OHT_KAFKA_S2_IP · OHT_KAFKA_CONTROLLER_BIND_IP)가 다 있어야 한다" } }
    $selfIp = $clusterIps[$ClusterNode]; $peer = 3 - $ClusterNode; $peerIp = $clusterIps[$peer]
    if (-not ($Down -or $Status)) {
        $mineNow = @(Get-NetIPAddress -AddressFamily IPv4 | Select-Object -ExpandProperty IPAddress)
        if ($mineNow -notcontains $selfIp) { Abort "이 PC 는 S$ClusterNode($selfIp) 가 아니다(이 PC: $($mineNow -join ', ')). S1/S2 cmd 를 바꿔 눌렀거나 IP 가 바뀌었다 — 바뀌었으면 $ClusterEnv 의 세 IP 를 고쳐 세 PC 모두 같게." }
        if ($bind -ne $selfIp) { Abort "$EnvFile 의 OHT_LB_BIND_IP=$bind 가 S$ClusterNode IP($selfIp)와 다르다. 이 PC LAN IP 로 고친다." }
        $want = [ordered]@{ OHT_KAFKA_NODE_ID = "$ClusterNode"; OHT_KAFKA_PEER_ID = "$peer"; OHT_KAFKA_PEER_IP = $peerIp; OHT_KAFKA_CONTROLLER_IP = $clusterIps[3]; OHT_DIST_KAFKA_BIND_IP = $selfIp }
        $fix = @($want.Keys | Where-Object { $cfg[$_] -ne $want[$_] })
        if ($fix.Count -gt 0) {
            $text = [IO.File]::ReadAllText((Join-Path $script:RepoRoot $EnvFile))
            foreach ($k in $fix) {
                if ($text -match "(?m)^$k=") { $text = $text -replace "(?m)^$k=.*$", "$k=$($want[$k])" }
                else { $text = $text.TrimEnd("`r", "`n") + "`n$k=$($want[$k])`n" }
            }
            [IO.File]::WriteAllText((Join-Path $script:RepoRoot $EnvFile), $text, (New-Object Text.UTF8Encoding $false))
            Warn "$EnvFile 에 클러스터 노드 키를 적었다: $(($fix | ForEach-Object { "$_=$($want[$_])" }) -join ' · ')"
            $cfg = Read-EnvFile $EnvFile
        } else { Ok "노드 키 있음(S$ClusterNode = kafka-$ClusterNode $selfIp · 상대 kafka-$peer $peerIp · 컨트롤러 kafka-3 $($clusterIps[3]))" }
    }
    # 공용 값이 s.env 를 덮는다(compose 도 같은 순서). 아래 검사 · 안내는 실제로 쓰일 값으로.
    $over = @($cl.Keys | Where-Object { $cfg.ContainsKey($_) -and $cfg[$_] -ne $cl[$_] -and $_ -notlike 'OHT_KAFKA_*_IP' -and $_ -ne 'OHT_KAFKA_CONTROLLER_BIND_IP' })
    foreach ($k in $cl.Keys) { $cfg[$k] = $cl[$k] }
    if (-not ($Down -or $Status)) {
        if ($over.Count -gt 0) { Info "공용 값이 s.env 와 다른 키 $($over.Count)개는 공용 값으로 뜬다: $($over -join ', ')" }
        Ok "공용 시험 값: 워커 $($cfg['OHT_DIST_STORE_CONCURRENCY']) · poll $($cfg['OHT_DIST_STORE_MAX_POLL_RECORDS']) · writer $($cfg['OHT_DIST_RUST_STORE_WRITERS']) · 파티션 $($cfg['OHT_KAFKA_CLUSTER_PARTITIONS']) · ingest 대기 $($cfg['OHT_DIST_RUST_INGEST_QUEUE_KBYTES']) KiB · 한도 $($cfg['OHT_DIST_INGEST_MEM_LIMIT'])"
    }
}
$dbUser = if ($cfg['OHT_CLICKHOUSE_USER']) { $cfg['OHT_CLICKHOUSE_USER'] } else { 'oht' }
$dbPass = if ($cfg['OHT_CLICKHOUSE_PASSWORD']) { $cfg['OHT_CLICKHOUSE_PASSWORD'] } else { 'oht_local_dev' }

if (-not (Start-DockerDesktop 4)) { Abort "Docker 가 뜨지 않음. Docker Desktop 오류창이 있으면 Quit 을 누르고(Reset 금지) 다시 실행." }
Ok "Docker $(docker version --format '{{.Server.Version}}')"

if ($Status) {
    docker compose @compose ps
    foreach ($a in $agents) { if (Test-Path (Get-AgentEnvPath $a)) { docker compose @(Get-AgentCompose $a) ps } }
    exit 0
}
if ($Down) {
    # 에이전트가 붙어 있으면 파이프라인 네트워크 삭제가 실패한다 → 에이전트 먼저.
    foreach ($a in $agents) { if (Test-Path (Get-AgentEnvPath $a)) { docker compose @(Get-AgentCompose $a) down } }
    docker compose @compose down
    if ($LASTEXITCODE -ne 0) { Abort "서버 내리기 실패 — docker compose -p $Project ps" }
    Ok "서버 내렸다(volume 유지, DB PC 는 그대로)"
    Exit-Launcher 0
}

# ---- BUF-313 클러스터 전환: 샤드(예전 1브로커)가 떠 있으면 저장이 끝났는지(lag 0) 보여 주고 물은 뒤 내린다 ----------
if ($ClusterNode) {
    Step "Kafka 클러스터 준비 (S$ClusterNode)"
    $kc = "$Project-kafka-1"
    $kRunning = "$(docker ps --filter "name=^/$kc$" --format '{{.Names}}')"
    if ($kRunning -and -not (docker port $kc 19693 2>$null)) {
        Warn "이 PC 에 샤드 Kafka(클러스터 아님)가 떠 있다. 클러스터는 새 볼륨이라 샤드에 남은 로그는 옮기지 않는다 — 발생기를 멈추고 lag 가 0 인지 본다."
        $desc = @(docker exec $kc /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group oht-store-v1 2>$null)
        $lag = 0; $rows = 0
        foreach ($line in $desc) {
            $cols = @("$line".Trim() -split '\s+')
            if ($cols.Count -ge 6 -and $cols[0] -eq 'oht-store-v1' -and $cols[5] -match '^\d+$') { $lag += [long]$cols[5]; $rows++ }
        }
        if ($rows -gt 0) { Info "샤드 store lag 합계 $lag (파티션 $rows 개)" } else { Info "lag 를 읽지 못했다(store 그룹 없음 · Kafka 응답 없음). 직접: docker exec $kc /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group oht-store-v1" }
        if ($lag -gt 0) { Warn "아직 저장 안 된 로그 $lag 줄이 샤드에 있다. 기다렸다 다시 실행하면 0 이 된다(지금 내리면 이 줄들은 DB 에 안 들어간다)." }
        $yes = (Read-Host "  샤드 서버를 내리고(볼륨 유지) 클러스터로 바꿀까요? (Y/N)") -match '^[Yy]'
        if (-not $yes) { Abort "그대로 둔다. lag 0 뒤 다시 실행." }
        foreach ($a in $agents) { if (Test-Path (Get-AgentEnvPath $a)) { docker compose @(Get-AgentCompose $a) down 2>$null | Out-Null } }
        docker compose -p $Project down
        if ($LASTEXITCODE -ne 0) { Abort "샤드 내리기 실패 — 예전 런처로 -Down 뒤 다시(서버 켜기 (Rust, LB 없이 · S1/S2).cmd -Down)" }
        Ok "샤드 내렸다(볼륨 ${Project}_kafka-data 그대로 — 되돌릴 때 다시 쓴다)"
    } elseif ($kRunning) { Ok "이미 클러스터 Kafka 가 떠 있다 — 설정만 맞춰 다시 up" }
    $cip = $clusterIps[3]
    if (Test-Tcp $cip 19693 3000) { Ok "LB PC 컨트롤러 $cip`:19693 닿음" }
    else { Warn "LB PC 컨트롤러 $cip`:19693 이 안 닿는다 — LB PC 에서 'Kafka 컨트롤러 켜기 (LB PC).cmd' 를 먼저. 이대로면 상대 S 가 뜰 때까지 이 브로커는 과반을 못 모은다." }
    if (Test-Tcp $peerIp 19693 3000) { Ok "상대 S$peer $peerIp`:19693 닿음" }
    else { Info "상대 S$peer($peerIp) 는 아직 — 상대도 클러스터 cmd 로 켜면 붙는다(토픽은 브로커 2대가 다 붙은 뒤 store 가 만든다)" }
}

# ---- OPS-817 후속 샤드 전환: 클러스터 브로커가 떠 있으면 저장이 끝났는지(lag 0) 보여 주고 물은 뒤 내린다 ----------
#   샤드는 예전 볼륨(${Project}_kafka-data)을 다시 쓰고, 클러스터 볼륨에 남은 로그는 옮기지 않는다.
if ($Shard) {
    Step "Kafka 샤드 준비"
    $kc = "$Project-kafka-1"
    $kRunning = "$(docker ps --filter "name=^/$kc$" --format '{{.Names}}')"
    if ($kRunning -and (docker port $kc 19693 2>$null)) {
        $kcPort = if ($cfg['OHT_KAFKA_CLIENT_PORT']) { $cfg['OHT_KAFKA_CLIENT_PORT'] } else { '19692' }
        Warn "이 PC 에 Kafka 클러스터 브로커가 떠 있다. 샤드는 예전 볼륨이라 클러스터에 남은 로그는 옮기지 않는다 — 발생기를 멈추고 lag 가 0 인지 본다."
        $desc = @(docker exec $kc timeout 30 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "localhost:$kcPort" --describe --group oht-store-v1 2>$null)
        $lag = 0; $rows = 0
        foreach ($line in $desc) {
            $cols = @("$line".Trim() -split '\s+')
            if ($cols.Count -ge 6 -and $cols[0] -eq 'oht-store-v1' -and $cols[5] -match '^\d+$') { $lag += [long]$cols[5]; $rows++ }
        }
        if ($rows -gt 0) { Info "클러스터 store lag 합계 $lag (파티션 $rows 개)" } else { Info "lag 를 읽지 못했다(store 그룹 없음 · 상대 브로커 없음). 직접: docker exec $kc /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:$kcPort --describe --group oht-store-v1" }
        if ($lag -gt 0) { Warn "아직 저장 안 된 로그 $lag 줄이 클러스터에 있다. 기다렸다 다시 실행하면 0 이 된다(지금 내리면 이 줄들은 DB 에 안 들어간다)." }
        $yes = (Read-Host "  클러스터 서버를 내리고(볼륨 유지) 샤드로 바꿀까요? (Y/N)") -match '^[Yy]'
        if (-not $yes) { Abort "그대로 둔다. lag 0 뒤 다시 실행." }
        foreach ($a in $agents) { if (Test-Path (Get-AgentEnvPath $a)) { docker compose @(Get-AgentCompose $a) down 2>$null | Out-Null } }
        docker compose -p $Project down
        if ($LASTEXITCODE -ne 0) { Abort "클러스터 내리기 실패 — 클러스터 cmd 로 -Down 뒤 다시(서버 켜기 (Rust, 클러스터 · S1/S2).cmd -Down)" }
        Ok "클러스터 내렸다(볼륨 ${Project}_kafka-cluster-data 그대로 — 클러스터 cmd 로 다시 켜면 이어서 쓴다)."
        Info "LB PC 의 Kafka 컨트롤러(oht-kraft)는 샤드에서 쓰지 않는다 — 11-09 와 같게 하려면 LB PC 에서 'Kafka 컨트롤러 켜기 (LB PC).cmd -Down'(볼륨 유지)"
    } elseif ($kRunning) { Ok "이미 샤드 Kafka 가 떠 있다 — 설정만 맞춰 다시 up" }
    # store · ingest 는 같은 PC 의 Kafka 를 Docker 네트워크 안(kafka:9092)으로 읽고 쓴다. LAN 주소면 Docker Desktop 포트 프록시를 지난다.
    $kb = if ($cfg['OHT_DIST_KAFKA_BOOTSTRAP']) { $cfg['OHT_DIST_KAFKA_BOOTSTRAP'] } else { 'kafka:9092' }
    if ($kb -eq 'kafka:9092') { Ok "ingest · store → Kafka $kb (같은 PC Docker 네트워크 안)" }
    else { Warn "$EnvFile 의 OHT_DIST_KAFKA_BOOTSTRAP=$kb — 같은 PC Kafka 를 LAN 주소로 지난다(Docker 포트 프록시 경유). 4대 예시 기본값은 kafka:9092. 고치지 않고 이대로 띄운다." }
}

# ---- 설정 검사: 이 PC 의 DB 로 조용히 저장되는 것을 막는다(배치 C′ S2 처럼 DB 를 읽는 컨테이너가 없으면 건너뛴다) ----------
if ($dbClients.Count -gt 0 -and (-not $dbUrl -or $dbUrl -match '^https?://(clickhouse|oht-db|localhost|127\.0\.0\.1)(:|/|$)')) {
    Abort "$EnvFile 의 OHT_DIST_CLICKHOUSE_URL='$dbUrl' 은 DB PC 가 아니다. http://<DB IP>:18623 으로 고친다(이대로면 서버 안 DB 에 저장된다)."
}
if ($bind -eq '0.0.0.0') { Abort "OHT_LB_BIND_IP=0.0.0.0 금지. 이 PC 의 시험 LAN IP 를 적는다." }
$mine = @(Get-NetIPAddress -AddressFamily IPv4 | Select-Object -ExpandProperty IPAddress)
if ($bind -eq '127.0.0.1') { Warn "LB 바인드가 127.0.0.1 이라 발생기가 못 붙는다(같은 PC 시험용). $EnvFile 에 이 PC LAN IP 를 적는다." }
elseif ($mine -notcontains $bind) { Abort "$EnvFile 의 LB 바인드 IP $bind 가 이 PC 주소($($mine -join ', '))에 없다. IP 가 바뀌었으면 고치고 발생기 설정(S IP)도 같이 고친다." }

# ---- 이 PC 의 기존 DB ---------------------------------------------------------------
$oldDb = @(docker ps --filter "label=com.docker.compose.project=$Project" --filter 'label=com.docker.compose.service=clickhouse' --format '{{.Names}}')
if ($oldDb.Count -gt 0) {
    Warn "이 PC 에 기존 DB 컨테이너가 떠 있다: $($oldDb -join ', '). 자원을 나눠 쓰므로 멈춘다(데이터 volume 은 그대로 남고, DB PC 로 옮겨지지는 않는다)."
    $yes = $StopOldDb
    if (-not $yes) { $yes = (Read-Host "  멈출까요? (Y/N)") -match '^[Yy]' }
    if (-not $yes) { Abort "기존 DB 를 멈춘 뒤 다시 실행. docker stop $($oldDb -join ' ')" }
    docker stop $oldDb | Out-Null
    if ($LASTEXITCODE -ne 0) { Abort "기존 DB 정지 실패: $($oldDb -join ', ')" }
    Ok "기존 DB 정지: $($oldDb -join ', ')"
}

# ---- DB PC 연결(먼저 떠 있어야 한다). 이 PC 에 DB 를 읽는 컨테이너(store · api)가 있을 때만 ----------------------------
if ($dbClients.Count -gt 0) {
    Step "DB PC 연결 확인 ($dbUrl)"
    $ping = Invoke-CurlRetry -Url "$dbUrl/ping"
    if ("$ping".Trim() -ne 'Ok.') { Abort "$dbUrl/ping 실패($ping). DB PC 에서 'DB 켜기' 를 먼저 하고, DB PC 방화벽에서 18623 을 이 PC 에 열었는지 확인." }
    Ok "/ping → Ok."
    $dbAuth = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("$dbUser`:$dbPass"))
    $one = (curl.exe --noproxy "*" --max-time 10 -sS -H "Authorization: $dbAuth" --data-binary 'SELECT 1' "$dbUrl/" 2>$null) -join ''
    if ("$one".Trim() -ne '1') { Abort "DB 계정 질의 실패(사용자 $dbUser). $EnvFile 의 OHT_CLICKHOUSE_USER/PASSWORD 를 DB PC 의 db.env 와 맞춘다." }
    Ok "계정 $dbUser 질의 성공"
} else { Info "이 PC 에는 DB 를 읽는 컨테이너가 없다(배치 C′ S2) — DB 연결 검사 생략" }

# ---- Rust 이미지(overlay 는 pull_policy never · build 없음) ----------------------------------
if ($Rust) {
    $cfgIngestImg = if ($cfg['OHT_DIST_RUST_INGEST_IMAGE']) { $cfg['OHT_DIST_RUST_INGEST_IMAGE'] } else { $rustImages[0] }
    $cfgStoreImg = if ($cfg['OHT_DIST_RUST_STORE_IMAGE']) { $cfg['OHT_DIST_RUST_STORE_IMAGE'] } else { $rustImages[1] }
    # 배치 B 에서는 이 PC 에 store 가 없으니 store 이미지는 D 에 있으면 된다.
    $rustImages = if ($NoStore) { @($cfgIngestImg) } else { @($cfgIngestImg, $cfgStoreImg) }
    $noImg = @($rustImages | Where-Object { docker image inspect $_ *> $null; $LASTEXITCODE -ne 0 })
    if ($noImg.Count -gt 0) { Abort "Rust 이미지 없음: $($noImg -join ', ') — bench\kit\Rust 이미지 만들기.cmd(인터넷 필요) 또는 다른 PC 의 tar 를 이미지 넣기.cmd 로" }
    Ok "Rust 이미지 있음: $($rustImages -join ', ')"
}
# 다른 구현이 떠 있으면 먼저 내린다(같은 project · 같은 서비스 이름이라 이미지만 바뀌지만, 소비자 그룹 재배정 · 상태 파일이 섞이지 않게).
if ((Test-Path $implPath) -and ("$(Get-Content $implPath -TotalCount 1)".Trim() -ne $impl)) {
    $prev = "$(Get-Content $implPath -TotalCount 1)".Trim()
    $running = @(docker ps --filter "label=com.docker.compose.project=$Project" --filter 'label=com.docker.compose.service=ingest-1' --format '{{.Image}}')
    if ($running.Count -gt 0) {
        Warn "지금 떠 있는 서버는 $prev 구현($($running -join ', '))이다. $impl 로 바꾸려면 먼저 내린다: bench\kit\서버 켜기$(if ($prev -eq 'rust') { ' (Rust)' }).cmd -Down"
        Abort "구현 전환은 -Down 뒤에. Kafka 데이터를 비우려면 down 뒤 docker volume rm ${Project}_kafka-data (docs/infra/4pc-runbook/README.md §6)"
    }
}

# ---- 기동 ----------------------------------------------------------------------
docker compose @compose config --quiet
if ($LASTEXITCODE -ne 0) { Abort "compose 설정 검사 실패 — $EnvFile 확인" }
if ($Build) {
    docker compose @compose build
    if ($LASTEXITCODE -ne 0) { Abort "이미지 빌드 실패" }
}
# 포트가 붙었는지 볼 컨테이너: LB 가 이 PC 에 없으면(배치 C′ · 클러스터) ingest-1(18080).
$upProbe = if ($NoLb) { "$Project-ingest-1-1" } else { "$Project-lb-1" }
if (-not (Invoke-ComposeUpRetry -ComposeArgs $compose -Containers @($upProbe) -Tries 12)) {
    Abort "up 이 계속 실패. 포트 $(if ($NoLb) { $ingestPort } else { $lbPort }) 점유(netstat -ano) 또는 Windows 바인딩 오류(같은 명령 재실행, 안 되면 Docker Desktop 재시작)"
}
[IO.File]::WriteAllText($implPath, "$impl`n", (New-Object Text.UTF8Encoding $false))
[IO.File]::WriteAllText($layoutPath, "$layout`n", (New-Object Text.UTF8Encoding $false))

Step "서버 검사 ($impl · 배치 $layout)"
$db = "$(docker ps -a --filter "label=com.docker.compose.project=$Project" --filter 'label=com.docker.compose.service=clickhouse' --filter 'status=running' --format '{{.Names}}')"
if ($db) { Abort "서버 쪽 DB 컨테이너가 떠 있다: $db" }
Ok "이 PC 에 DB 컨테이너 없음"
if ($NoStore) {
    $st = "$(docker ps --filter "label=com.docker.compose.project=$Project" --filter 'label=com.docker.compose.service=store' --format '{{.Names}}')"
    if ($st) { Abort "배치 B 인데 이 PC 에 store 가 떠 있다: $st. 배치 A 로 띄운 서버를 먼저 내린다(서버 켜기.cmd -Down)." }
    Ok "이 PC 에 store 없음(D 가 띄운다)"
}
# 어느 이미지가 떠 있는지 — 비교 실험에서 가장 먼저 틀리는 곳이라 이름으로 확인한다.
foreach ($svc in $localWorkers) {
    $img = "$(docker ps --filter "label=com.docker.compose.project=$Project" --filter "label=com.docker.compose.service=$svc" --format '{{.Image}}')"
    $isRs = $img -like '*-rs:*'
    if ($Rust -and -not $isRs) { Abort "$svc 이미지가 Rust 가 아니다: $img" }
    if (-not $Rust -and $isRs) { Abort "$svc 이미지가 Rust 다($img). Java 실험이면 -Down 뒤 다시" }
    Ok "$svc 이미지 $img"
}
foreach ($svc in $dbClients) {
    # 컨테이너 안에서 본 DB 연결이다. Docker 네트워크가 192.168.0.0/20 을 받으면 PC 에서는 닿아도 여기서 실패한다.
    # Rust 이미지(debian slim)에는 curl 이 없어 같은 네트워크의 lb(wget 있음)에서 서비스 이름으로 찌른다.
    # LB 가 이 PC 에 없으면(배치 C′ · 클러스터) 그 컨테이너 안 bash /dev/tcp 로(Rust · Temurin 이미지 모두 bash 있음).
    # 클러스터 S 의 store 는 브로커 2대가 다 붙어야 토픽을 만든다 — 상대가 아직이면 짧게 보고 안내만.
    $tries = 36; $soft = $false
    if ($ClusterNode -and $svc -eq 'store' -and -not (Test-Tcp $peerIp 19692 2000)) { $tries = 6; $soft = $true }
    $ready = ''
    for ($i = 0; $i -lt $tries; $i++) {
        if ($Rust -and -not $NoLb) { $ready = (docker compose @compose exec -T lb wget -qO- --timeout=5 "http://${svc}:8080/actuator/health/readiness" 2>$null) -join '' }
        elseif ($NoLb) { $ready = (docker compose @compose exec -T $svc bash -c "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /actuator/health/readiness HTTP/1.0\r\n\r\n' >&3 && cat <&3" 2>$null) -join '' }
        else { $ready = (docker compose @compose exec -T $svc curl -fsS --max-time 5 http://127.0.0.1:8080/actuator/health/readiness 2>$null) -join '' }
        if ($ready -match '"status":"UP"\s*}\s*$') { break }
        Start-Sleep -Seconds 5
    }
    if ($soft -and $ready -notmatch '"status":"UP"\s*}\s*$') { Info "store readiness 는 아직 — 상대 S$peer 브로커가 붙으면 토픽을 만들고 UP 이 된다. 상대를 켠 뒤: 이 cmd -Status 또는 docker compose -p $Project logs store"; continue }
    if ($ready -notmatch '"status":"UP"\s*}\s*$') { Abort "$svc readiness 가 UP 이 아니다. docker network inspect ${Project}_default 의 대역이 DB IP 와 겹치는지 확인. docker compose -p $Project logs $svc" }
    Ok "$svc readiness UP (컨테이너 → DB)"
}
# ingest 확인. Rust 이미지에는 curl 이 없다 — LB 가 있으면 lb 의 wget 으로, 없으면(배치 C′) 컨테이너 안 bash /dev/tcp 로 찌른다.
# readiness(토픽 메타데이터)는 Rust ingest 에서 D 의 store 가 토픽을 만든 뒤에야 UP 이므로(GPT 검토 1) 배치 C′ 에서는 liveness 를 필수로, readiness 는 안내만.
function Get-IngestHealth([string]$Kind) {
    if ($Rust -and -not $NoLb) { return (docker compose @compose exec -T lb wget -qO- --timeout=5 "http://ingest:8080/actuator/health/$Kind" 2>$null) -join '' }
    if ($Rust) { return (docker compose @compose exec -T ingest-1 bash -c "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /actuator/health/$Kind HTTP/1.0\r\n\r\n' >&3 && cat <&3" 2>$null) -join '' }
    return (docker compose @compose exec -T ingest-1 curl -fsS --max-time 5 "http://127.0.0.1:8080/actuator/health/$Kind" 2>$null) -join ''
}
if ($NoLb) {
    $live = ''
    for ($i = 0; $i -lt 36; $i++) { $live = Get-IngestHealth 'liveness'; if ($live -match '"status":"UP"') { break }; Start-Sleep -Seconds 5 }
    if ($live -notmatch '"status":"UP"') { Abort "ingest liveness 가 UP 이 아니다. docker compose -p $Project logs ingest-1" }
    Ok "ingest liveness UP (컨테이너 :8080)"
    $ready = Get-IngestHealth 'readiness'
    if ($ready -match '"status":"UP"\s*}\s*$') { Ok "ingest readiness UP (컨테이너 → Kafka 토픽)" }
    elseif ($ClusterNode) { Info "ingest readiness 는 아직 UP 이 아니다 — 브로커 2대가 붙고 store 가 토픽(oht.logs.v1)을 만든 뒤 UP 이 된다. 상대 S 를 켠 뒤 G 런처가 다시 확인한다." }
    elseif ($Shard) { Warn "ingest readiness 가 아직 UP 이 아니다 — 같은 PC 의 store 가 토픽(oht.logs.v1)을 만든 뒤 UP 이 된다. docker compose -p $Project logs store" }
    else { Info "ingest readiness 는 아직 UP 이 아니다 — Rust ingest 는 D 의 store 가 토픽(oht.logs.v1)을 만든 뒤 UP 이 된다. D 에서 'DB+store 켜기' 뒤 G 런처가 다시 확인한다." }
    $lbUp = "$(docker ps --filter "label=com.docker.compose.project=$Project" --filter 'label=com.docker.compose.service=lb' --format '{{.Names}}')"
    if ($lbUp) { Abort "배치 C′ 인데 이 PC 에 lb 가 떠 있다: $lbUp. 배치 B 로 띄운 서버를 먼저 내린다(-Down)." }
    Ok "이 PC 에 LB 없음(G 에 있다)"
    $hostOk = Test-Tcp $bind ([int]$ingestPort) 3000
    if ($hostOk) { Ok "호스트 포트 $bind`:$ingestPort → ingest-1 열림(G 의 LB 가 붙을 주소)" } else { Warn "호스트 포트 $bind`:$ingestPort 가 아직 안 열렸다 — docker compose -p $Project ps 의 PORTS 확인" }
} else {
    if ($Rust) {
        $ready = Get-IngestHealth 'readiness'
        if ($ready -match '"status":"UP"\s*}\s*$') { Ok "ingest readiness UP (컨테이너 → Kafka)" } else { Warn "ingest readiness 가 아직 UP 이 아니다($ready). docker compose -p $Project logs ingest-1" }
    }
    $health = Invoke-CurlRetry -Url "http://$bind`:$lbPort/healthz" -CodeOnly
    if ($health -ne '200') { Abort "LB /healthz → $health (200 이어야)" }
    Ok "LB http://$bind`:$lbPort/healthz → 200"
}

# ---- BUF-313 Kafka 클러스터 확인(안내만 — 상대가 아직이면 투표자 · 토픽이 덜 보이는 것이 정상) ----------------------
if ($ClusterNode) {
    Step "Kafka 클러스터 확인 (S$ClusterNode)"
    $kc = "$Project-kafka-1"; $kb = "localhost:$(if ($cfg['OHT_KAFKA_CLIENT_PORT']) { $cfg['OHT_KAFKA_CLIENT_PORT'] } else { '19692' })"
    $q = @(docker exec $kc timeout 30 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server $kb describe --status 2>$null)
    $leader = ($q | Where-Object { $_ -match '^LeaderId:' }) -replace '^LeaderId:\s*', ''
    $voters = ($q | Where-Object { $_ -match '^CurrentVoters:' }) -replace '^CurrentVoters:\s*', ''
    if ($leader -match '^\d+$' -and [int]$leader -ge 0) { Ok "컨트롤러 리더 $leader · 투표자 $voters" }
    else { Warn "아직 컨트롤러 리더가 없다(투표자 과반 미달). LB PC 컨트롤러 · 상대 S 중 하나가 붙으면 생긴다. 확인: docker exec $kc /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server $kb describe --replication" }
    $t = "$(docker exec $kc timeout 30 /opt/kafka/bin/kafka-topics.sh --bootstrap-server $kb --describe --topic oht.logs.v1 2>$null | Select-Object -First 1)"
    if ($t -match 'PartitionCount:\s*(\d+).*ReplicationFactor:\s*(\d+)') {
        $ret = if ($t -match 'retention\.ms=(\d+)') { $Matches[1] } else { '?' }
        $minIsr = if ($t -match 'min\.insync\.replicas=(\d+)') { $Matches[1] } else { '?' }
        $pc = ([regex]::Match($t, 'PartitionCount:\s*(\d+)')).Groups[1].Value; $rf = ([regex]::Match($t, 'ReplicationFactor:\s*(\d+)')).Groups[1].Value
        if ($pc -eq $cfg['OHT_KAFKA_CLUSTER_PARTITIONS'] -and $rf -eq '2' -and $ret -eq '86400000') { Ok "토픽 oht.logs.v1 파티션 $pc · 복제 $rf · min ISR $minIsr · 보존 $ret ms(1일)" }
        else { Warn "토픽 oht.logs.v1 파티션 $pc · 복제 $rf · min ISR $minIsr · 보존 $ret — 기대 $($cfg['OHT_KAFKA_CLUSTER_PARTITIONS']) · 2 · 1 · 86400000. 예전 볼륨이거나 store 이미지가 BUF-313 이전(Rust 이미지 만들기.cmd)" }
    } else { Info "토픽 oht.logs.v1 아직 없음 — 두 브로커가 다 붙은 뒤 store 가 만든다" }
    $qline = "$(docker logs "$Project-ingest-1-1" 2>&1 | Select-String 'kafka producer queue' | Select-Object -Last 1)"
    if ($qline) { Ok "ingest $($qline -replace '^.*(kafka producer queue)', '$1')" }
    else { Warn "ingest 로그에 'kafka producer queue' 줄이 없다 — Rust 이미지가 BUF-313 이전이다. bench\kit\Rust 이미지 만들기.cmd 뒤 다시(버퍼 env 가 무시된다)" }
}

# ---- OPS-818 실시간 위치 · 레일 맵(s.env 가 켰을 때만 확인 · 안내, 아무것도 고치지 않는다) ----------------------
#   서버 2대는 Kafka 클러스터(BUF-312, 결정 0039) 위에서 켠다 — 위치 복사본도 클러스터에 하나라 따로 넣을 주소 · 방화벽이 없다.
#   api 있는 PC(S1, 클러스터는 S2 도 — OPS-821): 맵 경로 · 맵 파일 · api 응답을 본다. api 없는 S: 스위치만.
$liveOn = ("$($cfg['OHT_LIVE_ENABLED'])".Trim().ToLower() -in @('true', 'on', 'yes', '1'))
$mapPath = "$($cfg['OHT_DIST_MAP_PATH'])".Trim()
if (-not ($Down -or $Status)) {
    Step "실시간 위치 · 레일 맵 (OPS-818)"
    if (-not $liveOn) {
        Info "실시간 위치 꺼짐(s.env OHT_LIVE_ENABLED=$($cfg['OHT_LIVE_ENABLED'])) — 처리량 비교 실험 기본값. 켜는 법: docs/infra/4pc-runbook/S-서버.md §0′-1"
    } else {
        Ok "실시간 위치 켜짐(OHT_LIVE_ENABLED=true) — ingest 가 oht.live.v1 에 복사하고 api 가 읽는다. 서버 2대면 두 PC 모두 true · Kafka 클러스터(BUF-312)"
        if ($mapPath) {
            $mapDir = "$($cfg['OHT_DIST_MAP_DIR'])".Trim()
            if (-not $mapDir) { $mapDir = '../data/ohtsim/map' }
            if (-not [IO.Path]::IsPathRooted($mapDir)) { $mapDir = Join-Path (Join-Path $script:RepoRoot 'infra') $mapDir }
            $mapFile = Join-Path $mapDir ([IO.Path]::GetFileName($mapPath))
            if (Test-Path $mapFile) { Ok "레일 맵 파일 있음($([IO.Path]::GetFileName($mapPath)) → 컨테이너 $mapPath)" }
            else { Warn "레일 맵 파일이 없다: $mapFile — /api/v1/map 은 503 MAP_UNAVAILABLE. 파일을 넣거나 OHT_DIST_MAP_PATH 를 비운다." }
        } else {
            Info "레일 맵 꺼짐(OHT_DIST_MAP_PATH 비어 있음) — /api/v1/map 은 404. 켜려면 data/ohtsim/map/ 에 파일을 두고 OHT_DIST_MAP_PATH=/opt/oht-map/<파일>."
        }
        if ($NoLb -and $Api) {
            $apiBind = if ($cfg['OHT_DIST_API_BIND_IP']) { $cfg['OHT_DIST_API_BIND_IP'] } else { $bind }
            foreach ($p in '/api/v1/map', '/api/v1/live/snapshot') {
                $code = (curl.exe --noproxy "*" -s -o NUL -w '%{http_code}' --max-time 10 "http://$apiBind`:$apiPort$p" 2>$null) -join ''
                Info "GET http://$apiBind`:$apiPort$p → $code$(if ($p -like '*snapshot' -and $code -eq '503') { ' (막 띄웠으면 재생 중일 수 있다 — 잠시 뒤 다시)' })"
            }
        }
    }
}

# ---- 관측 에이전트(S→O) ------------------------------------------------------------
if ($NoObs) {
    Info "관측 에이전트 생략(-NoObs)"
} else {
    Step "관측 에이전트"
    $S = Load-Settings
    if ($OIp) { $S.oIp = $OIp; Save-Settings $S }
    if (-not (Test-ResourceImages)) { foreach ($a in $agents) { $a.Resources = $false } }
    foreach ($a in $agents) {
        $lines = @(
            "# ops814-s-up 이 만든 서버 관측 에이전트 env (infra/compose.obs-agent.yml 용)",
            "OHT_OBS_REMOTE_URL=http://$($S.oIp):9090/api/v1/write",
            "OHT_OBS_HOST_LABEL=$($a.Label)",
            "OHT_OBS_AGENT_USER=agent",
            "OHT_OBS_SECRETS_DIR=$(Fwd (Get-ObsSecretsDir))",
            "OHT_OBS_TARGETS=$($a.Targets)",
            "OHT_OBS_RESOURCES=$(if ($a.Resources) { 'on' } else { 'off' })",
            "OHT_OBS_PIPELINE_NETWORK=${Project}_default"
        )
        [IO.File]::WriteAllText((Get-AgentEnvPath $a), (($lines -join "`n") + "`n"), (New-Object Text.UTF8Encoding $false))
        $ac = Get-AgentCompose $a
        $out = docker compose @ac up -d 2>&1 | ForEach-Object { "$_" }
        if ($LASTEXITCODE -ne 0) { Warn "$($a.Project) up 실패(서버는 떠 있음): $($out | Select-Object -Last 2)"; continue }
        # 첫 긁기(15초 간격)를 기다린다. down 인 대상이 남으면 대시보드에 "관측 실패"로 보인다.
        $state = ''
        for ($i = 0; $i -lt 8; $i++) {
            Start-Sleep -Seconds 5
            $state = (docker compose @ac exec -T agent wget -qO- 'http://127.0.0.1:9090/api/v1/targets?state=active' 2>$null) -join ''
            if ($state -match '"health":"up"' -and $state -notmatch '"health":"(down|unknown)","scrapePool":"(?!agent)') { break }
        }
        if ($state -match '"health":"down"') { Warn "$($a.Project) 에 못 긁는 대상이 있다 — docker compose -p $($a.Project) logs agent" }
        else { Ok "$($a.Project)($($a.Targets), host=$($a.Label)) 수집 중" }
    }
    if (-not (Test-Tcp $S.oIp 9090)) { Warn "O($($S.oIp):9090) 에 안 닿음. 에이전트는 최대 4시간 쌓아 두고 다시 보낸다. 주소가 틀리면 -OIp 로 다시 실행." }
    # 2026-11-12: 서버만 뜨고 관측 에이전트가 빠져 지표가 안 들어오던 일이 잦았다. 두 개(서버 · Kafka) 모두 실행 중인지 마지막에 다시 본다.
    $missing = @($agents | Where-Object { -not "$(docker compose @(Get-AgentCompose $_) ps -q --status running agent 2>$null)".Trim() } | ForEach-Object { $_.Project })
    if ($missing.Count) { Warn ("관측 에이전트가 떠 있지 않다: {0} — 이 PC 지표가 O 에 안 들어간다. 같은 cmd 를 다시 실행(서버는 그대로 두고 에이전트만 다시 뜬다)" -f ($missing -join ', ')) }
    else { Ok ("관측 에이전트 {0}개 실행 중: {1}" -f $agents.Count, (($agents | ForEach-Object { "$($_.Project)(host=$($_.Label))" }) -join ' · ')) }
}

Write-Host ""
Write-Host "  구현          $impl  ($($localWorkers -join ' · ') 이미지는 위 '서버 검사' 참고)" -ForegroundColor Cyan
if ($NoLb) {
    Write-Host "  배치 C′       LB 는 G 에: G 의 설정 창에 S$(if ($ClusterNode) { $ClusterNode } elseif ($Shard) { $(if ($ObsLabel -like '*-2') { '2' } else { '1' }) } elseif ($Api) { '1' }) IP = $bind (ingest 포트 $ingestPort$(if ($Api) { " · api 포트 $apiPort" })). infra/lb/genlb.env 의 OHT_LB_INGEST_UPSTREAMS 에 '$bind`:$ingestPort'$(if ($Api) { " · OHT_LB_API_UPSTREAMS 에 '$bind`:$apiPort'(OPS-821, S1 · S2 둘 다)" }) 가 들어간다" -ForegroundColor Cyan
    Write-Host "  방화벽        New-NetFirewallRule -DisplayName `"OHT dist ingest`" -Direction Inbound -Protocol TCP -LocalPort $ingestPort -RemoteAddress <G IP> -Action Allow" -ForegroundColor Cyan
    if ($Api) { Write-Host "                New-NetFirewallRule -DisplayName `"OHT dist api`" -Direction Inbound -Protocol TCP -LocalPort $apiPort -RemoteAddress <G IP> -Action Allow" -ForegroundColor Cyan }
} else {
    Write-Host "  발생기 설정   S IP = $bind , LB 포트 = $lbPort (바뀐 게 없으면 그대로)" -ForegroundColor Cyan
}
if ($NoStore) {
    $dIp = if ($dbUrl -match '^https?://([^:/]+)') { $Matches[1] } else { '<D IP>' }
    Write-Host "  $(if ($NoLb) { '배치 C′' } else { '배치 B ' })       store 는 D 에서 띄운다: bench\kit\DB+store 켜기$(if ($Rust) { ' (Rust)' }).cmd  (D 의 db.env: OHT_DIST_KAFKA_BOOTSTRAP$(if ($NoLb -and -not $Api) { '_2' })=$bind`:$kafkaPort$(if ($NoLb) { ' — S1 은 OHT_DIST_KAFKA_BOOTSTRAP, S2 는 _2' }))" -ForegroundColor Cyan
    Write-Host "  방화벽        관리자 PowerShell(이 도구는 안 바꾼다. D IP 가 다르면 고친다):" -ForegroundColor Cyan
    Write-Host "                New-NetFirewallRule -DisplayName `"OHT dist kafka`" -Direction Inbound -Protocol TCP -LocalPort $kafkaPort -RemoteAddress $dIp -Action Allow" -ForegroundColor Cyan
}
if ($ClusterNode) {
    Write-Host "  클러스터      S$ClusterNode = kafka-$ClusterNode($selfIp) · 상대 S$peer $peerIp · 컨트롤러 kafka-3 $($clusterIps[3]). 켜는 순서 LB PC 컨트롤러 → S1 → S2, 그다음 LB · 발생기" -ForegroundColor Cyan
    Write-Host "  공용 값       $ClusterEnv (s.env 의 같은 키를 덮는다). 조건을 바꾸면 이 파일을 고쳐 세 PC 가 같은 커밋을 받는다" -ForegroundColor Cyan
    Write-Host "  store 멤버    docker exec $Project-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19692 --describe --group oht-store-v1 --members   (두 PC 합쳐 워커 수 × 2)" -ForegroundColor Cyan
    Write-Host "  장애 시험     docs/infra/4pc-runbook/S-서버.md §0′-2 표. 되돌리기: 서버 켜기 (Rust, 샤드 · S1/S2).cmd (클러스터 lag 를 보여 주고 물은 뒤 내린다)" -ForegroundColor Cyan
}
if ($Shard) {
    Write-Host "  샤드          Kafka 는 이 PC 1브로커(볼륨 ${Project}_kafka-data · 복제 1 · 파티션 24). store 는 이 PC 샤드만 읽는다. ingest 설정은 s.env 값(클러스터 공용 env 를 겹치지 않는다)" -ForegroundColor Cyan
    Write-Host "  store 멤버    docker exec $Project-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group oht-store-v1 --members" -ForegroundColor Cyan
    Write-Host "  LB PC         Kafka 컨트롤러는 샤드에서 안 쓴다: Kafka 컨트롤러 켜기 (LB PC).cmd -Down. LB 는 그대로(G 런처가 S1 · S2 18080 · 18081)" -ForegroundColor Cyan
    Write-Host "  클러스터로    LB PC 컨트롤러 켜기 → 서버 켜기 (Rust, 클러스터 · S1/S2).cmd (샤드 lag 를 보여 주고 물은 뒤 내린다)" -ForegroundColor Cyan
}
Write-Host "  전수 대조     python -m bench.multi_agent verify ... --clickhouse $dbUrl   (logs_v2 + log_failures identity)" -ForegroundColor Cyan
Write-Host "  내리기        bench\kit\서버 켜기$(if ($ClusterNode) { " (Rust, 클러스터 · S$ClusterNode)" } elseif ($Shard) { " (Rust, 샤드 · S$(if ($ObsLabel -like '*-2') { '2' } else { '1' }))" } elseif ($NoLb) { " ($(if ($Rust) { 'Rust, ' })LB 없이 · S$(if ($Api) { '1' } else { '2' }))" } elseif ($Rust -and $NoStore) { ' (Rust, store 없이)' } elseif ($Rust) { ' (Rust)' } elseif ($NoStore) { ' (store 없이)' }).cmd -Down   (down -v 는 쓰지 않는다)" -ForegroundColor Cyan
if ($Rust) { Write-Host "  Rust 안내     /actuator/prometheus 는 Rust 도 낸다(SRV-216). 비는 패널은 Spring 전용(JVM GC · 힙 · Tomcat · kafka_producer)뿐. 비교는 08 핵심 지표 10." -ForegroundColor Cyan }
Exit-Launcher 0
