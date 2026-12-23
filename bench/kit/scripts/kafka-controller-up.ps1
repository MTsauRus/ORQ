# BUF-312 · BUF-313 LB PC 의 Kafka 컨트롤러 3번(kafka-3, infra/compose.kafka-controller.yml, project oht-kraft). 더블클릭: bench\kit\Kafka 컨트롤러 켜기 (LB PC).cmd
#   bench\kit\scripts\kafka-controller-up.ps1          띄우고 S1 · S2 와 닿는지 · 투표 상태
#   bench\kit\scripts\kafka-controller-up.ps1 -Status  상태만
#   bench\kit\scripts\kafka-controller-up.ps1 -Down    내리기(볼륨 유지 — 로그 데이터는 없고 클러스터 메타데이터만)
# 주소는 세 PC 공용 infra/dist/cluster/kafka-cluster.env(OHT_KAFKA_S1_IP · OHT_KAFKA_S2_IP · OHT_KAFKA_CONTROLLER_BIND_IP).
# S1 · S2 보다 먼저 켠다. 이것만 떠 있으면 투표자 1/3 이라 리더가 없는 것이 정상이고, S1 이 붙으면 과반(2/3)이 된다.
[CmdletBinding()]
param([switch]$Down, [switch]$Status, [string]$ClusterEnv = 'infra/dist/cluster/kafka-cluster.env', [string]$Project = 'oht-kraft')
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'

$compose = @('--env-file', $ClusterEnv, '-p', $Project, '-f', 'infra/compose.kafka-controller.yml')
$ctr = "$Project-kafka-controller-1"
Step "Kafka 컨트롤러 3번(LB PC) $(if ($Down) { '내리기' } elseif ($Status) { '상태' } else { '띄우기' })"
if (-not (Test-Path $ClusterEnv)) { Abort "$ClusterEnv 없음 — LJT_BUF-313 이 들어간 dev 를 받는다(git pull)" }
$cl = Read-EnvFile $ClusterEnv
$ctl = $cl['OHT_KAFKA_CONTROLLER_BIND_IP']; $s1 = $cl['OHT_KAFKA_S1_IP']; $s2 = $cl['OHT_KAFKA_S2_IP']
if (-not ($ctl -and $s1 -and $s2)) { Abort "$ClusterEnv 에 세 PC IP(OHT_KAFKA_S1_IP · OHT_KAFKA_S2_IP · OHT_KAFKA_CONTROLLER_BIND_IP)가 다 있어야 한다" }
Info "주소: 컨트롤러(이 PC) $ctl · S1 $s1 · S2 $s2  ($ClusterEnv)"

if (-not (Start-DockerDesktop 4)) { Abort "Docker 가 뜨지 않음. Docker Desktop 오류창이 있으면 Quit 을 누르고(Reset 금지) 다시 실행." }

function Show-Quorum {
    # 과반이 없으면 리더가 없다(LeaderId -1 또는 응답 없음). timeout 으로 묶어 오래 멈추지 않게.
    $q = @(docker exec $ctr timeout 30 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-controller "localhost:19693" describe --status 2>$null)
    $leader = ($q | Where-Object { $_ -match '^LeaderId:' }) -replace '^LeaderId:\s*', ''
    $voters = ($q | Where-Object { $_ -match '^CurrentVoters:' }) -replace '^CurrentVoters:\s*', ''
    if ($leader -match '^\d+$') { Ok "투표 리더 $leader · 투표자 $voters" }
    else { Info "아직 투표 리더 없음 — S1 · S2 중 하나가 클러스터 cmd 로 뜨면 과반(2/3)이 된다" }
}

if ($Status) {
    docker compose @compose ps
    Show-Quorum
    exit 0
}
if ($Down) {
    docker compose @compose down
    if ($LASTEXITCODE -ne 0) { Abort "내리기 실패 — docker compose -p $Project ps" }
    Ok "컨트롤러 내렸다(볼륨 ${Project}_kafka-controller-data 유지). 클러스터를 쓰는 동안 내리면 S 한 대 장애 때 과반을 못 모은다. 샤드(서버 켜기 (Rust, 샤드 · S1/S2).cmd)에서는 쓰지 않는다."
    Exit-Launcher 0
}

$mine = @(Get-NetIPAddress -AddressFamily IPv4 | Select-Object -ExpandProperty IPAddress)
if ($mine -notcontains $ctl) { Abort "이 PC 는 LB PC($ctl)가 아니다(이 PC: $($mine -join ', ')). IP 가 바뀌었으면 $ClusterEnv 의 세 IP 를 고쳐 세 PC 모두 같게." }
docker compose @compose config --quiet
if ($LASTEXITCODE -ne 0) { Abort "compose 설정 검사 실패 — $ClusterEnv 확인" }
$out = docker compose @compose up -d 2>&1 | ForEach-Object { "$_" }
if ($LASTEXITCODE -ne 0) { Abort "up 실패: $($out | Select-Object -Last 2). 19693 점유(netstat -ano | findstr 19693) 확인" }
$state = ''
for ($i = 0; $i -lt 12; $i++) { $state = "$(docker inspect -f '{{.State.Status}}' $ctr 2>$null)"; if ($state -eq 'running') { break }; Start-Sleep -Seconds 2 }
if ($state -ne 'running') { Abort "컨트롤러가 running 이 아니다($state). docker logs $ctr" }
Ok "컨트롤러 running — $ctl`:19693 공개"

Step "S1 · S2 와 닿는지(19693)"
foreach ($p in @(@('S1', $s1), @('S2', $s2))) {
    if (Test-Tcp $p[1] 19693 2000) { Ok "$($p[0]) $($p[1]):19693 닿음" } else { Info "$($p[0]) $($p[1]):19693 아직 — 그 PC 에서 '서버 켜기 (Rust, 클러스터 · $($p[0])).cmd'" }
}
Show-Quorum

# BUF-313 · OPS-821 LB 장애 우회: 이 PC 의 LB(genlb.env)가 MAX_FAILS 0 · NEXT_UPSTREAM non_idempotent · api_pool S1 · S2 인지
# (고치지 않고 알려만 준다).
Step "이 PC LB 설정(infra/lb/genlb.env)"
$lbEnv = 'infra/lb/genlb.env'
if (Test-Path $lbEnv) {
    $lb = Read-EnvFile $lbEnv
    $mf = if ($lb.ContainsKey('OHT_LB_UPSTREAM_MAX_FAILS')) { $lb['OHT_LB_UPSTREAM_MAX_FAILS'] } else { '0(기본)' }
    $nu = if ($lb.ContainsKey('OHT_LB_NEXT_UPSTREAM') -and "$($lb['OHT_LB_NEXT_UPSTREAM'])".Trim()) { "$($lb['OHT_LB_NEXT_UPSTREAM'])".Trim() } else { 'non_idempotent(기본)' }
    if ($mf -notlike '0*') { Warn "OHT_LB_UPSTREAM_MAX_FAILS=$mf — 0 으로(1 이상이면 순간 실패에 S 를 통째로 빼 재전송이 몰린다, BUF-313)" } else { Ok "MAX_FAILS $mf" }
    if ($nu -like 'off*') { Warn "OHT_LB_NEXT_UPSTREAM=off — 죽은 S 로 간 요청이 바로 실패한다. non_idempotent 로(또는 줄을 지운다)" }
    elseif ($nu -like 'connect*') { Warn "OHT_LB_NEXT_UPSTREAM=connect — S 가 본문을 받은 뒤 실패한 요청은 502 → 차량 재전송. 결정 0047 는 non_idempotent(또는 줄을 지운다)" }
    else { Ok "NEXT_UPSTREAM $nu" }
    $ups = $lb['OHT_LB_INGEST_UPSTREAMS']
    if ($ups -and ($ups -notmatch [regex]::Escape($s1) -or $ups -notmatch [regex]::Escape($s2))) { Warn "OHT_LB_INGEST_UPSTREAMS=$ups 에 S1 $s1 · S2 $s2 가 다 있지 않다" } elseif ($ups) { Ok "LB upstream $ups" }
    # OPS-821: 클러스터에서는 S2 도 api(18081)를 띄우므로 조회도 두 대로.
    $apiUps = $lb['OHT_LB_API_UPSTREAMS']
    if ($apiUps -and ($apiUps -notmatch [regex]::Escape($s1) -or $apiUps -notmatch [regex]::Escape($s2))) { Warn "OHT_LB_API_UPSTREAMS=$apiUps 에 S1 · S2 가 다 있지 않다 — 클러스터는 S2 도 api 를 띄운다(OPS-821): OHT_LB_API_UPSTREAMS=$s1`:18081 $s2`:18081" } elseif ($apiUps) { Ok "LB api_pool $apiUps" }
    Info "바꿨으면 LB 를 다시 띄운다('2 발생기 켜기.cmd' 또는 docker compose --env-file $lbEnv -p oht-genlb -f infra/compose.lb.gen.yml up -d)"
} else { Info "$lbEnv 없음 — '2 발생기 켜기.cmd' 가 예시로 만든다(MAX_FAILS 0 · non_idempotent)" }
# OPS-821: 대시보드 화면(OPS-819, infra/dist/dash.env)을 이 PC 에 띄웠으면 그 upstream 도 S1 · S2 인지.
$dashEnv = 'infra/dist/dash.env'
if (Test-Path $dashEnv) {
    $de = Read-EnvFile $dashEnv
    $dUps = if ("$($de['OHT_DASH_API_UPSTREAMS'])".Trim()) { "$($de['OHT_DASH_API_UPSTREAMS'])".Trim() } else { "$($de['OHT_DASH_API_UPSTREAM'])".Trim() }
    if ($dUps -notmatch [regex]::Escape($s1) -or $dUps -notmatch [regex]::Escape($s2)) { Warn "대시보드($dashEnv) api upstream '$dUps' 에 S1 · S2 가 다 있지 않다 — OHT_DASH_API_UPSTREAMS=$s1`:18081 $s2`:18081 후 docker compose --env-file $dashEnv -p oht-dash -f infra/compose.dash.yml up -d" }
    else { Ok "대시보드 api upstream $dUps" }
}

Write-Host ""
Write-Host "  다음          S1 → S2 에서 '서버 켜기 (Rust, 클러스터 · S1/S2).cmd'. 그다음 이 PC 의 LB · 발생기('2 발생기 켜기.cmd')" -ForegroundColor Cyan
Write-Host "  상태 · 내리기 이 cmd -Status / -Down (down -v 는 쓰지 않는다)" -ForegroundColor Cyan
Write-Host "  샤드로        S 가 '서버 켜기 (Rust, 샤드 · S1/S2).cmd' 로 바뀌면 이 컨트롤러는 쓰지 않는다 — 이 cmd -Down(볼륨 유지)" -ForegroundColor Cyan
Exit-Launcher 0
