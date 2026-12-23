# OPS-814 발생기(G) 띄우기 — 발사(run)는 하지 않는다. 발사는 ops814-run.ps1(GUI "실험 시작").
# 더블클릭: 부하테스트용\발생기 켜기.cmd
#   bench\kit\scripts\ops814-g-up.ps1                      설정 파일 값으로 새 namespace 를 prepare → preflight → 발생기 → baseline → (realtime) agent → 관측 에이전트(G→O)
#   bench\kit\scripts\ops814-g-up.ps1 -Vehicles 10          대수만 바꿔서
#   bench\kit\scripts\ops814-g-up.ps1 -Down                 현재 namespace(ops814-current.json) 정지(volume 유지)
#   bench\kit\scripts\ops814-g-up.ps1 -Status               현재 namespace 상태
#   bench\kit\scripts\ops814-g-up.ps1 -DryRun               무엇을 할지만
# 끝나면 data\scratch\QA-915\kit\ops814-current.json 에 namespace · manifest · baseline 을 남긴다. run.ps1 이 그걸 읽어 발사한다.
param(
    [int]$Vehicles, [ValidateSet('file', 'realtime')][string]$Mode, [int]$DurationSec, [int]$DrainTimeoutSec,
    [ValidateSet('peak', 'daily', 'idle')][string]$Profile, [string]$SIp, [int]$LbPort, [string]$OIp,
    [string]$Namespace, [string]$Evidence, [switch]$NoStopOthers, [switch]$Down, [switch]$Status, [switch]$DryRun,
    [int]$DevicesPerAgent, [ValidateSet('gzip', 'none')][string]$Compress, [int]$SimWorkers = -1, [switch]$Yes,
    [ValidateSet('volume', 'bind')][string]$RunsStorage, [string]$DevicePrefix, [int]$Seed = -1,
    [ValidateSet('rust', 'python')][string]$Generator,
    # OPS-817 배치 C′: LB 를 이 PC 에(-LbAt g) · S2 IP(비우면 1S). 설정 창이 저장한 값을 쓰고, 여기서는 덮어쓸 때만.
    [ValidateSet('g', 's')][string]$LbAt, [string]$S2Ip
)
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
if (-not $Status) { Enter-SingleInstance 'generator' }

$S = Load-Settings
$b = $PSBoundParameters
if ($b.ContainsKey('Vehicles'))        { $S.vehicles = $Vehicles }
if ($b.ContainsKey('Mode'))            { $S.mode = $Mode }
if ($b.ContainsKey('DurationSec'))     { $S.durationSec = $DurationSec }
if ($b.ContainsKey('DrainTimeoutSec')) { $S.drainTimeoutSec = $DrainTimeoutSec }
if ($b.ContainsKey('Profile'))         { $S.profile = $Profile }
if ($b.ContainsKey('SIp'))             { $S.sIp = $SIp }
if ($b.ContainsKey('LbPort'))          { $S.lbPort = $LbPort }
if ($b.ContainsKey('OIp'))             { $S.oIp = $OIp }
if ($b.ContainsKey('DevicesPerAgent')) { $S.devicesPerAgent = $DevicesPerAgent }
if ($SimWorkers -ge 0)                  { $S.simWorkers = $SimWorkers }
if ($b.ContainsKey('Compress'))        { $S.agentCompress = if ($Compress -eq 'none') { '' } else { $Compress } }
if ($b.ContainsKey('RunsStorage'))     { $S.runsStorage = $RunsStorage }
if ($b.ContainsKey('DevicePrefix'))    { $S.devicePrefix = $DevicePrefix }
if ($Seed -ge 0)                        { $S.seed = $Seed }
if ($b.ContainsKey('Generator'))       { $S.generator = $Generator }
if ($b.ContainsKey('LbAt'))            { $S.lbOnG = ($LbAt -eq 'g') }
if ($b.ContainsKey('S2Ip'))            { $S.s2Ip = $S2Ip }
if (-not $S.generator) { $S.generator = 'rust' }
if (-not $S.memThresholdPct -or [int]$S.memThresholdPct -lt 1) { $S.memThresholdPct = 70 }
$MemPct = [int]$S.memThresholdPct
$env:OHT_KIT_MEM_THRESHOLD_PCT = "$MemPct"        # 도구(bench.multi_agent)의 메모리 게이트 상한. 100 = 끄기
if ($NoStopOthers) { $S.stopOthers = $false }
if (-not $script:Py) { Abort "python 을 찾지 못함" }

# ---- 상태 · 내리기 ---------------------------------------------------------------
$cur = Load-State
if ($Status) {
    if (-not $cur) { Info "띄워 둔 namespace 없음"; exit 0 }
    Info "현재 namespace: $($cur.namespace) ($($cur.vehicles)대 · $($cur.mode) · 띄운 시각 $($cur.startedAt))"
    $r = Invoke-Tool @('status', '--manifest', $cur.manifest); Write-Host $r.Raw
    docker ps --filter "label=oht.qa915.namespace=$($cur.namespace)" --format "  {{.Names}}`t{{.Status}}"
    exit 0
}
if ($Down) {
    # 배치 C′: LB(oht-genlb)는 namespace 와 별개 수명. namespace 가 없어도 LB 가 떠 있으면 내린다.
    if ([bool]$S.lbOnG -or "$(docker ps -q --filter 'label=com.docker.compose.project=oht-genlb' 2>$null)") { Stop-GenLb }
    if (-not $cur) { Info "띄워 둔 namespace 없음"; exit 0 }
    Step "현재 namespace $($cur.namespace) 정지"
    Invoke-Tool @('unlock', '--manifest', $cur.manifest) | Out-Null
    $r = Invoke-Tool @('stop', '--manifest', $cur.manifest, '--simulator')
    Stop-GObsAgent $cur.namespace
    if ($r.Code -eq 0) { Ok "정지 (컨테이너 $(@($r.Json.stopped).Count)개 + 관측 에이전트)" } else { Warn "정지 실패 — $(ToolMsg $r)" }
    Clear-State
    Exit-Launcher 0
}

# ---- 값 검사 -----------------------------------------------------------------------
$V = [int]$S.vehicles; $Dur = [int]$S.durationSec; $Drain = [int]$S.drainTimeoutSec
# 2026-11-12 연속 발생: 시간을 정하지 않고 '발생 정지'(GUI) 를 누를 때까지 발생한다. runner 상한(6시간)을 생성 시간으로 쓰고,
# 발생기가 1시간보다 오래된 파일을 지워(--retain-hours 1) 디스크를 묶는다. 파일이 지워지므로 source-manifest · verify 는 하지 않는다.
$Cont = ("$($S.continuous)".Trim() -match '^(?i:true|1|yes|on)$')
if ($Cont) { $Dur = 21600; if ($S.mode -ne 'realtime') { Abort "연속 발생은 realtime 모드에서만 (지금 $($S.mode))" } }
$DPA = [int]$S.devicesPerAgent; $Compress = [string]$S.agentCompress
if ($DPA -lt 1 -or $DPA -gt 500) { Abort "장비/agent 는 1~500 (지금 $DPA)" }
$VMax = if ($DPA -eq 1) { 2000 } else { 9999 }
if ($V -lt 1 -or $V -gt $VMax) { Abort "대수는 1~$VMax (지금 $V, 장비/agent $DPA)" }
$AgentCount = [int][math]::Ceiling($V / $DPA)        # 띄울 agent(컨테이너) 수 — 메모리 예측 단위
# 묶음 agent 메모리: 1대 2.5 MiB + 32 MiB 로 올려 잡는다
$PerAgentMiB = if ($DPA -gt 1) { [int][math]::Ceiling($DPA * 2.5 + 32) } else { 0 }
# 한도는 여유를 두어 장비당 8 MiB 로 잡는다
$MemLimitMiB = if ($DPA -gt 1) { [int][math]::Ceiling($DPA * 8 + 64) } else { 64 }
if ($Dur -lt 10 -or $Dur -gt 21600) { Abort "생성 시간은 10~21600초 (지금 $Dur)" }
if ($cur -and -not $DryRun) {
    $st = Invoke-Tool @('status', '--manifest', $cur.manifest)
    $hasRun = $st.Json -and $st.Json.runs -and $st.Json.runs.hasRecord
    if ($st.Json -and [int]$st.Json.running -gt 0 -and -not $hasRun) {
        $diff = @(Get-SettingsDiff $cur $S)
        if ([bool]$cur.continuous -ne $Cont) { $diff += "연속 발생: $([bool]$cur.continuous) → $Cont" }
        if ($diff.Count -eq 0) {
            Ok "같은 값으로 이미 떠 있다($($cur.namespace), agent $($st.Json.running)개). 새로 켜지 않는다 — 바로 '실험 시작'"
            Exit-Launcher 0
        }
        Warn "떠 있는 발생기 $($cur.namespace) 는 아직 발사 전이고 지금 설정과 다르다. 정지하고 지금 설정으로 새로 켠다"
        $diff | ForEach-Object { Info "  $_" }
        $ReplaceCur = $true
    }
}
if (-not $Namespace) {
    $prefix = if ($S.mode -eq 'realtime') { 'rt' } else { 'f' }
    $base = '{0}{1}-{2}' -f $prefix, $V, (Get-Date -Format 'MMdd-HHmmss')
    $Namespace = $base; $n = 2
    while (Test-Path (Join-Path $script:QaRoot $Namespace)) { $Namespace = "$base-$n"; $n++ }
}
if ($Namespace -notmatch '^[a-z0-9][a-z0-9-]{1,23}$') { Abort "namespace 는 소문자·숫자·- 2~24자 (지금 $Namespace)" }

New-Item -ItemType Directory -Force $script:LogDir | Out-Null
if (-not $DryRun) { $script:Transcript = Join-Path $script:LogDir "$Namespace-up.log"; Start-Transcript -Path $script:Transcript -Force | Out-Null }

Step "발생기 띄우기 설정"
Info "namespace : $Namespace"
Info "대수      : $V · 모드 $($S.mode) · 프로파일 $($S.profile)"
Info ("발생기    : {0} · 프로세스 {1} (0=자동)" -f $(if ($S.generator -eq 'rust') { 'rust (data\ohtsim-rs\bin\ohtsim-linux)' } else { 'python (data\oht-log-simulator\ohtsim.pyz)' }), [int]$S.simWorkers)
$genPath = if ($S.generator -eq 'rust') { 'data\ohtsim-rs\bin\ohtsim-linux' } else { 'data\oht-log-simulator\ohtsim.pyz' }
if (-not (Test-Path (Join-Path $script:RepoRoot $genPath))) { Abort "발생기 파일 없음: $genPath (팀이 정한 방법으로만 옮길 것. rust 는 ohtsim-rs-bin-*.zip 을 data\ 에 풀면 data\ohtsim-rs\bin\ 가 생긴다)" }
if ($DPA -gt 1) { Info ("Fluent Bit 청크 상한: prepare 가 storage.max_chunks_up = {0} (장비 수 × 4) · 입력당 Mem_Buf_Limit 4M 으로 주입(QA-916 5차)" -f ($DPA * 4)) }
if ($S.runsStorage -notin 'volume', 'bind') { Abort "발생 폴더는 volume 또는 bind (지금 $($S.runsStorage))" }
if ([string]$S.devicePrefix -cnotmatch '^[A-Za-z0-9][A-Za-z0-9_-]{0,11}$') { Abort "장비 ID 접두어는 영문·숫자로 시작하는 1~12자 (지금 '$($S.devicePrefix)')" }
if ([long]$S.seed -lt 0 -or [long]$S.seed -gt 2147483647) { Abort "seed 는 0~2147483647 (지금 $($S.seed))" }
Info ("장비 ID   : {0}-0001 ~ {0}-{1:D4} · seed {2}" -f $S.devicePrefix, $V, [int]$S.seed)
Info ("발생 폴더 : {0}" -f $(if ($S.runsStorage -eq 'volume') { "Docker 볼륨 qa915-a-$Namespace-runs" } else { 'Windows 폴더(bind, 실시간 약 2,000대까지)' }))
Info ("agent     : {0}개 (장비/agent {1}) · 압축 {2} · mem_limit {3}m" -f $AgentCount, $DPA, $(if ($Compress) { $Compress } else { '없음' }), $MemLimitMiB)
if ($Cont) { Info ("생성 시간 : 연속 — '발생 정지' 를 누를 때까지(최대 {0:N0}시간) · 1시간 지난 발생 파일은 지움 · 대조(verify) 없음 · 전송 대기 상한 {1}초" -f ($Dur / 3600), $Drain) }
else { Info ("생성 시간 : {0}초 · 전송 대기 상한 {1}초 (발사 때 씀)" -f $Dur, $Drain) }
$lan = Get-LanIp
if (-not $lan) { if ($DryRun) { Warn "192.168.x.x 주소 없음" } else { Abort "192.168.x.x 주소 없음 — 공유기(ipTIME)에 연결한 뒤 다시" } }
# OPS-817 배치 C′: LB 가 이 PC 면 발생기 목적지는 이 PC LAN IP(hairpin), S IP 들은 LB 의 upstream 이 된다.
$LbOnG = [bool]$S.lbOnG
$targetHost = if ($LbOnG -and $lan) { $lan.IPAddress } elseif ($LbOnG) { '<이 PC IP>' } else { $S.sIp }
if ($LbOnG) {
    if ("$($S.s2Ip)".Trim() -and "$($S.s2Ip)".Trim() -notmatch '^\d{1,3}(\.\d{1,3}){3}$') { Abort "S2 IP 형식이 아니다: '$($S.s2Ip)'" }
    Info "LB 위치   : 이 PC(G) http://$targetHost`:$($S.lbPort) → ingest_pool [$(Get-GenLbUpstreams $S)] · api_pool [$($S.sIp):$([int]$S.apiPort)$(if ("$($S.s2Ip)".Trim()) { " + S2 $("$($S.s2Ip)".Trim()):$([int]$S.apiPort) 열려 있으면" })]$(if (-not "$($S.s2Ip)".Trim()) { ' (S2 비어 있음 = 1S 기준선)' })"
} else {
    Info "S LB      : http://$($S.sIp):$($S.lbPort)"
}
Info "O 관측기  : http://$($S.oIp):9090 (host=$($S.gLabel))"
$link = $S.linkType
if ($link -eq 'auto') { $link = if ($lan -and $lan.InterfaceAlias -like 'Wi-Fi*') { 'wifi' } else { 'wired' } }
if ($lan) { Info "G IP      : $($lan.IPAddress) ($link)" }
# .cmd 를 바로 누르면 마지막으로 저장한 값으로 켜진다. 설정 창에서 켤 때는 창이 이미 물어봤다(-Yes).
if (-not $Yes -and -not $DryRun) {
    Write-Host ""
    $ans = Read-Host "  위 값으로 켤까요? 값을 바꾸려면 N 을 누른 뒤 '3 OHT 실험' 창에서 고치고 그 창의 ② 버튼으로 [Y/N]"
    if ($ans -notmatch '^[Yy]') { Info "취소 — 아무것도 바꾸지 않았다"; Exit-Launcher 0 }
}

# ---- 10대 초과 근거 ------------------------------------------------------------------
$evPaths = @()
if ($Evidence) { $evPaths = @($Evidence -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ }) }
elseif ($AgentCount -gt 10) {
    # 같은 묶음 크기로 잰 기록만 쓴다(도구가 다른 크기는 EVIDENCE_MISMATCH 로 거절). 키가 없는 옛 기록은 장비/agent 1.
    $cands = Get-ChildItem (Join-Path $script:QaRoot '*\records\evidence-*.json') -ErrorAction SilentlyContinue |
        Where-Object { $_.Name -match '^evidence-(normal|retry)-\d' } | ForEach-Object {
            try {
                $j = Get-Content $_.FullName -Raw | ConvertFrom-Json
                $jd = if ($null -ne $j.devicesPerAgent) { [int]$j.devicesPerAgent } else { 1 }
                if ($j.perAgentBytes -and $jd -eq $DPA) { [pscustomobject]@{ Path = $_.FullName; Label = $j.label; At = $j.at; Agents = $j.runningAgents; PerAgent = $j.perAgentBytes } }
            } catch { } }
    foreach ($label in 'normal', 'retry') { $pick = $cands | Where-Object Label -eq $label | Sort-Object At -Descending | Select-Object -First 1; if ($pick) { $evPaths += $pick.Path } }
    if ($evPaths.Count -eq 0 -and $DPA -eq 1) { Abort "agent 10개를 넘는 실험에는 이전 실험의 normal 측정 기록이 필요 — 먼저 10대 이하로 한 번 발사할 것" }
}
$evArg = ($evPaths | ForEach-Object { Fwd $_ }) -join ','
$perAgentArg = ''
if (-not $evArg -and $AgentCount -gt 10 -and $DPA -gt 1) {
    $perAgentArg = "${PerAgentMiB}m"
    Warn ("장비/agent {0} 로 잰 기록이 없어 운영자 값 --per-agent {1} 를 씀. 이번 실행의 normal 기록이 다음부터 근거가 된다" -f $DPA, $perAgentArg)
}
foreach ($p in $evPaths) { $j = Get-Content $p -Raw | ConvertFrom-Json; Info ("근거: {0} — {1}, agent {2}개, 1개당 {3:N1} MiB" -f (Split-Path $p -Leaf), $j.namespace, $j.runningAgents, ($j.perAgentBytes / 1MB)) }

# ---- config ---------------------------------------------------------------------------
$cfg = Get-Content (Join-Path $script:RepoRoot 'bench\multi_agent\examples\config.a.3.example.json') -Raw | ConvertFrom-Json
$cfg.namespace = $Namespace; $cfg.vehicles = $V; $cfg.targetHost = $targetHost; $cfg.targetPort = [int]$S.lbPort
$cfg.localDataRoot = Fwd (Join-Path $script:RepoRoot 'data'); $cfg.durationSec = $Dur; $cfg.drainTimeoutSec = $Drain; $cfg.profile = $S.profile
$cfg | Add-Member -NotePropertyName devicesPerAgent -NotePropertyValue $DPA -Force
$cfg | Add-Member -NotePropertyName agentCompress -NotePropertyValue $Compress -Force
$cfg | Add-Member -NotePropertyName simWorkers -NotePropertyValue ([int]$S.simWorkers) -Force
$cfg | Add-Member -NotePropertyName runsStorage -NotePropertyValue ([string]$S.runsStorage) -Force
$cfg | Add-Member -NotePropertyName generator -NotePropertyValue ([string]$S.generator) -Force
# 맵 모드(useMap): 설정 파일 값이 true · "true" · 1 이면 켠다. [bool]"false" 는 True 라 문자열로 비교한다.
$UseMap = ("$($S.useMap)".Trim() -match '^(?i:true|1|yes|on)$')
$cfg | Add-Member -NotePropertyName useMap -NotePropertyValue $UseMap -Force
if ($UseMap -and -not (Test-Path (Join-Path $script:RepoRoot "$(Split-Path (Split-Path $genPath -Parent) -Parent)\map\*.xlsx")) -and -not (Test-Path (Join-Path $script:RepoRoot "$(Split-Path $genPath -Parent)\map\*.xlsx"))) {
    Abort "맵 모드인데 레일 맵(*.xlsx)이 없다: $(Split-Path $genPath -Parent)\map 또는 그 위 map 폴더 — 팀이 정한 방법으로 맵 파일을 받거나, 설정 창에서 '맵 모드' 를 끈다"
}
if ($UseMap) { Info "맵 모드 켬(useMap) — 발생기가 $(Fwd (Join-Path $script:RepoRoot 'data'))/<발생기 폴더>/map/*.xlsx 를 --map 으로 쓴다" }
if ($env:OHT_KIT_MAX_CHUNKS_UP -match '^\d+$' -and [int]$env:OHT_KIT_MAX_CHUNKS_UP -gt 0) { $cfg | Add-Member -NotePropertyName agentMaxChunksUp -NotePropertyValue ([int]$env:OHT_KIT_MAX_CHUNKS_UP) -Force; Info "Fluent Bit storage.max_chunks_up 을 $env:OHT_KIT_MAX_CHUNKS_UP 으로 덮어씀(OHT_KIT_MAX_CHUNKS_UP, 자동값 대신)" }
$cfg.devicePrefix = [string]$S.devicePrefix; $cfg.seed = [int]$S.seed
if ($Cont) { $cfg | Add-Member -NotePropertyName continuous -NotePropertyValue $true -Force; $cfg | Add-Member -NotePropertyName retainHours -NotePropertyValue 1 -Force }
$cfg.agentMemoryLimit = "${MemLimitMiB}m"
$cfgPath = Join-Path $script:QaRoot "config.$Namespace.json"
if ($DryRun) { Step "DryRun — 아래 config 로 띄울 예정 (아무것도 바꾸지 않음)"; Write-Host ($cfg | ConvertTo-Json -Depth 5); Exit-Launcher 0 }

# ---- Docker · 이전 실험 ------------------------------------------------------------------
Step "1. Docker"
if (-not (Start-DockerDesktop 4)) { Abort "Docker 가 뜨지 않음 — Docker Desktop 오류창이 있으면 Quit(Reset 금지)" }
Ok "Docker 실행 중"
Step "2. 떠 있는 이전 실험 · Docker 주소 풀"
Stop-OtherNamespaces -Keep '' -S $S
if ($ReplaceCur) { Clear-State }     # 교체 중 실패해도 정지된 namespace 로 발사하지 않게
# 2026-11-12: 이전 실험 자동 정리. 켤 때마다 새 namespace 를 만들고 stop 은 아무것도 지우지 않아 정지 컨테이너 · 볼륨이 쌓였다
# (한 PC: 정지 컨테이너 242 · 볼륨 746 · 257 GB). 이제 끝난 namespace 의 컨테이너 · 볼륨 · 발생 파일을 지운다(purge).
# 기록(manifest · records · run record · source-manifest)은 남긴다. 발사했는데 source-manifest 가 없으면(대조 전 유일한 원본) 남기고 알린다.
# 끄기: ops814-settings.json 에 "autoCleanup": false (설정 창 칸 없음).
if (-not ("$($S.autoCleanup)".Trim() -match '^(?i:false|0|no|off)$')) {
    $olds = @(Get-ChildItem $script:QaRoot -Directory -ErrorAction SilentlyContinue | Where-Object {
        (Test-Path (Join-Path $_.FullName 'manifest.json')) -and -not (Test-Path (Join-Path $_.FullName 'purged.json')) -and -not (Test-Path (Join-Path $_.FullName 'purge-skip.json')) })
    if ($olds.Count) {
        Info "이전 실험 $($olds.Count)개 정리(컨테이너 · 볼륨 · 발생 파일, 기록은 남김)$(if ($olds.Count -gt 5) { ' — 처음 한 번은 수 분 걸릴 수 있다' })"
        $done = 0; $kept = @(); $old = @()
        $i = 0
        foreach ($d in $olds) {
            $i++; Write-Host ("    [{0}/{1}] {2}" -f $i, $olds.Count, $d.Name)      # 큰 발생 볼륨은 하나에 수십 초 — 멈춘 게 아님을 보인다
            $mf = Fwd (Join-Path $d.FullName 'manifest.json')
            $r = Invoke-Tool @('purge', '--manifest', $mf)
            # 창을 닫아 중단된 지난 정리가 남긴 잠금: 잡은 프로세스가 없으면 unlock 이 지우고 한 번 더.
            if ($r.Code -ne 0 -and $r.Json -and $r.Json.error -eq 'LOCK_HELD') {
                $u = Invoke-Tool @('unlock', '--manifest', $mf)
                if ($u.Code -eq 0) { $r = Invoke-Tool @('purge', '--manifest', $mf) }
            }
            if ($r.Code -eq 0) { $done++ }
            elseif ($r.Json -and $r.Json.error -eq 'WRONG_ROLE') { }       # 서버 PC(role b) namespace — 발생기 것이 아님
            elseif ($r.Json -and $r.Json.error -eq 'SOURCE_MANIFEST_MISSING') { $kept += $d.Name }
            elseif ($r.Json -and $r.Json.error -in 'MANIFEST_TAMPERED', 'MANIFEST_OUTDATED', 'MANIFEST_INVALID', 'MANIFEST_UNREADABLE', 'MANIFEST_PATH') {
                # 옛 도구 버전(10월)이 만든 manifest 는 지금 도구가 읽지 못한다 — 다음부터 건너뛰게 표시하고 한 줄로만 알린다.
                $old += $d.Name
                [IO.File]::WriteAllText((Join-Path $d.FullName 'purge-skip.json'), (@{ reason = $r.Json.error; at = (Get-Date).ToString('s') } | ConvertTo-Json), (New-Object Text.UTF8Encoding $false))
            }
            else { Warn "$($d.Name) 정리 실패 — $(ToolMsg $r)" }
        }
        Ok "이전 실험 $done 개 정리"
        if ($old.Count) { Info ("옛 도구 버전 실험 {0}개는 건너뜀(다음부터 묻지 않음, purge-skip.json): {1}" -f $old.Count, (($old | Select-Object -First 5) -join ', ')) }
        if ($kept.Count) { Warn ("source-manifest 가 없어 남김 {0}개: {1} — 지우려면 python -m bench.multi_agent purge --manifest data/scratch/QA-915/<ns>/manifest.json --force" -f $kept.Count, (($kept | Select-Object -First 5) -join ', ')) }
    }
}
$freed = Remove-StaleQa915Networks
if ($freed.Count) { Ok "끝난 실험 네트워크 $($freed.Count)개 정리: $($freed -join ', ')" }
$oldRuns = @(docker volume ls -q --filter label=oht.qa915.role=runs 2>$null | Where-Object { $_ })
if ($oldRuns.Count) {
    # 발생 볼륨은 실험마다 수 GB~수십 GB 다. 지우는 것은 실험 끝 질문이나 runs-volume remove 로만
    Warn ("남아 있는 발생 볼륨 {0}개: {1}" -f $oldRuns.Count, (($oldRuns | Select-Object -First 5) -join ', '))
    Info "  지우기: python -m bench.multi_agent runs-volume remove --manifest data/scratch/QA-915/<ns>/manifest.json (source-manifest 뒤)"
}
Assert-AddressPoolRoom 3

# ---- OPS-817 배치 C′: LB 를 이 PC 에 먼저 띄운다(S1 · S2 의 ingest 18080 이 떠 있어야 한다) -------------------------
if ($LbOnG) {
    Step "3-0. LB (이 PC · 배치 C′ · 결정 0038)"
    if (-not (Start-GenLb $S $lan.IPAddress)) { Abort "LB 를 띄우지 못했다. S1$(if ("$($S.s2Ip)".Trim()) { ' · S2' }) 에서 '서버 켜기 (LB 없이)' 가 먼저 떠 있어야 하고, S 방화벽 $([int]$S.ingestPort) 가 이 PC IP($($lan.IPAddress))에 열려 있어야 한다." }
}
# ---- prepare · preflight ----------------------------------------------------------------
Step "3. prepare · preflight"
if (-not (Test-Tcp $targetHost ([int]$S.lbPort))) { Abort "LB($targetHost`:$($S.lbPort)) 에 연결 안 됨 — $(if ($LbOnG) { '이 PC 의 LB(oht-genlb)가 떠 있는지 docker compose -p oht-genlb ps' } else { 'S 가 공유기에 있나(ping), S 의 compose · OHT_LB_BIND_IP · 방화벽(G 주소 허용) 확인' })" }
if (-not (Test-Tcp $S.oIp 9090)) { Warn "O($($S.oIp):9090) 에 연결 안 됨 — 관측 에이전트는 띄우되 O 가 받지 못한다. 관측기 켜기 먼저" }
[IO.File]::WriteAllText($cfgPath, ($cfg | ConvertTo-Json -Depth 5), (New-Object Text.UTF8Encoding $false))
$r = Invoke-Tool @('prepare', '--config', (Fwd $cfgPath))
if ($r.Code -ne 0 -or -not $r.Json.manifest) { Abort "prepare 실패 — $(ToolMsg $r)" }
$M = $r.Json.manifest
Ok "manifest $M"
$r = Invoke-Tool @('preflight', '--manifest', $M)
if ($r.Code -ne 0 -and $r.Json -and (Resolve-SubnetConflicts $r.Json)) {
    Info "겹치는 네트워크를 치웠으니 preflight 를 한 번 더"
    $r = Invoke-Tool @('preflight', '--manifest', $M)
}
if ($r.Code -ne 0) {
    $failed = @($r.Json.checks | Where-Object { -not $_.ok } | ForEach-Object { $_.name })
    Remove-Item -Recurse -Force (Join-Path $script:QaRoot $Namespace), $cfgPath -ErrorAction SilentlyContinue
    Abort "preflight 실패: $($failed -join ', ') (namespace $Namespace 는 지움)`n$($r.Raw)"
}
Ok "preflight 통과 (LB · ingest 도달$(if ($LbOnG) { ' — 이 PC LB 경유(hairpin)' }))"
if ($evArg -or $perAgentArg) {
    $ea = @('status', '--manifest', $M, '--estimate', "$AgentCount")
    if ($evArg) { $ea += @('--evidence', $evArg) } else { $ea += @('--per-agent', $perAgentArg) }
    $r = Invoke-Tool $ea
    $e = $r.Json.estimate
    if (-not $e -or -not $e.allowed) {
        # 아직 아무것도 띄우지 않았으니 빈 namespace 를 남기지 않는다
        Remove-Item -Recurse -Force (Join-Path $script:QaRoot $Namespace), $cfgPath -ErrorAction SilentlyContinue
        Abort ("메모리 예측 불허 ({0}) — 예상 VM 사용률 {1:P0}, 상한 {3}%. 대수를 줄이거나(3 → 10 → 100 순) 바로 전 단계를 먼저 돌리거나, 설정 파일(ops814-settings.json)의 memThresholdPct 를 올릴 것(100 = 끄기) (namespace {2} 는 지움)" -f $e.reason, $e.projectedRatio, $Namespace, $MemPct)
    }
    Ok ("메모리 예측 {0:P0} (상한 {1}%{2})" -f $e.projectedRatio, $MemPct, $(if ($MemPct -ge 100) { ' · 게이트 끔' } else { '' }))
}

# ---- 발생기 · baseline · agent · 관측 에이전트 ---------------------------------------------
Step "4. 발생기(simulator) · baseline"
$r = $null
for ($try = 1; $try -le 4; $try++) {
    # Windows Docker Desktop 의 일시 포트 바인딩 오류(invalid pointer address)는 같은 start 를 다시 치면 지나간다
    $r = Invoke-Tool @('start', '--manifest', $M, '--simulator')
    if ($r.Code -eq 0 -and $r.Json.complete) { break }
    if ($try -lt 4 -and $r.Raw -match 'invalid pointer address|ports are not available') { Warn "발생기 기동 재시도 $try/4 (Windows 포트 바인딩 오류)"; Start-Sleep -Seconds 6; continue }
    break
}
if ($r.Code -ne 0 -or -not $r.Json.complete) { Abort "발생기 기동 실패 — $(ToolMsg $r)" }
Ok "발생기 기동"
$r = Invoke-Tool @('measure', '--manifest', $M, '--label', 'baseline')
if ($r.Code -ne 0) { Abort "baseline 측정 실패 — $(ToolMsg $r)" }
$baseline = $r.Json.recordFile
Ok ("baseline VM {0:N2} GB" -f ($r.Json.vmUsedPeak / 1GB))

$agentsUp = 0
if ($S.mode -eq 'realtime') {
    Step "5. agent $AgentCount 개(장비 $V 대) 기동 (realtime: 발사 전에 먼저)"
    $a = @('start', '--manifest', $M); if ($evArg) { $a += @('--evidence', $evArg) }; if ($perAgentArg) { $a += @('--per-agent', $perAgentArg) }
    $r = $null
    for ($try = 1; $try -le 4; $try++) {
        $r = Invoke-Tool $a
        if ($r.Code -eq 0 -and $r.Json.complete) { break }
        if ($try -lt 4 -and $r.Raw -match 'invalid pointer address|ports are not available') { Warn "agent 기동 재시도 $try/4 (Windows 포트 바인딩 오류)"; Start-Sleep -Seconds 6; continue }
        break
    }
    if ($r.Code -ne 0 -or -not $r.Json.complete) { Abort "agent 기동 실패 — $(ToolMsg $r)" }
    $agentsUp = @($r.Json.started).Count
    Ok "agent $agentsUp 개 기동"
} else { Info "file 모드: agent 는 발사(run) 때 도구가 생성 뒤 띄운다" }

Step "6. 발생기 관측 에이전트 (G → O)"
$obsUp = $false
if ($S.mode -eq 'realtime') { $obsUp = Start-GObsAgent $Namespace $S } else { Info "file 모드: 발사 뒤 agent 네트워크가 생기면 run.ps1 이 띄운다" }

Save-State ([ordered]@{
    namespace = $Namespace; manifest = $M; config = (Fwd $cfgPath); vehicles = $V; mode = $S.mode; durationSec = $Dur; drainTimeoutSec = $Drain
    profile = $S.profile; sIp = $S.sIp; lbPort = [int]$S.lbPort; oIp = $S.oIp; gLabel = $S.gLabel; link = $link; evidence = $evArg
    lbOnG = $LbOnG; targetHost = $targetHost; s2Ip = [string]$S.s2Ip; ingestPort = [int]$S.ingestPort; continuous = $Cont
    perAgent = $perAgentArg; devicesPerAgent = $DPA; agents = $AgentCount; agentCompress = $Compress; simWorkers = [int]$S.simWorkers
    runsStorage = [string]$S.runsStorage; devicePrefix = [string]$S.devicePrefix; seed = [int]$S.seed; generator = [string]$S.generator; useMap = $UseMap; baseline = $baseline; agentsUp = $agentsUp; obsUp = $obsUp; startedAt = (Get-Date).ToString('yyyy-MM-dd HH:mm:ss')
})
# 상태 파일을 쓴 뒤에 O 확인(최대 60초) — 여기서 기다려도 GUI '실험 시작' 은 이미 가능하다.
if ($obsUp) { $S.namespace = $Namespace; [void](Wait-GObsVisible $S 60) }
Step "준비 끝"
Ok "namespace $Namespace 띄움. 발사는 GUI '실험 시작' 또는 bench\kit\scripts\ops814-run.ps1"
Info "상태: bench\kit\scripts\ops814-g-up.ps1 -Status · 내리기: -Down · 관측 화면 http://$($S.oIp):3000/d/oht-agent (02 수집)"
Exit-Launcher 0
