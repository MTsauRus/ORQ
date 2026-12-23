# OPS-814 발생기(G) 발사 — ops814-g-up.ps1 이 띄워 둔 namespace(data\scratch\QA-915\kit\ops814-current.json)에 run 을 한 번 보낸다.
# GUI(ops814-gui.ps1) "실험 시작"이 이 파일을 연다. 띄우기와 발사는 분리돼 있다: 띄운 적이 없으면 중단한다.
#   bench\kit\scripts\ops814-run.ps1              현재 namespace 로 발사 → 부하 중 normal 측정 → source-manifest → (O 기록 보관) → CSV
#   bench\kit\scripts\ops814-run.ps1 -DryRun      무엇을 할지만
#   bench\kit\scripts\ops814-run.ps1 -StopAfter   끝나면 이번 namespace 컨테이너 정지
#   bench\kit\scripts\ops814-run.ps1 -RunsVolume keep|remove   발생 볼륨(QA-916)을 묻지 않고 남기거나 지운다(기본 ask)
param([switch]$StopAfter, [switch]$NoArchive, [switch]$DryRun, [ValidateSet('ask', 'keep', 'remove')][string]$RunsVolume = 'ask')
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
Enter-SingleInstance 'generator'    # 띄우기(g-up)와 발사(run)는 같은 자물쇠 — 동시에 돌지 않는다

$S = Load-Settings
if ($StopAfter) { $S.stopAfter = $true }
if ($NoArchive) { $S.archiveAfter = $false }
if (-not $script:Py) { Abort "python 을 찾지 못함" }

$cur = Load-State
if (-not $cur) { Abort "띄워 둔 발생기가 없다 — 먼저 '발생기 켜기'(ops814-g-up.ps1)" }
$M = $cur.manifest; $Ns = $cur.namespace; $V = [int]$cur.vehicles; $Mode = $cur.mode; $Dur = [int]$cur.durationSec; $Drain = [int]$cur.drainTimeoutSec
# 묶음 agent(devicesPerAgent > 1)는 컨테이너 수 ≠ 대수. 옛 상태 파일엔 agents 가 없어 대수로 본다
$AgentsN = if ($cur.agents -is [int] -or $cur.agents -is [long]) { [int]$cur.agents } else { $V }
if (-not (Test-Path $M)) { Clear-State; Abort "manifest 가 없다($M) — 상태 파일을 지웠다. 다시 띄울 것" }

Step "발사 설정 (띄워 둔 namespace)"
Info "namespace : $Ns  (띄운 시각 $($cur.startedAt))"
Info "대수      : $V · 모드 $Mode · 프로파일 $($cur.profile)"
Info ("생성 시간 : {0}초 ({1:N1}분) · 전송 대기 상한 {2}초" -f $Dur, ($Dur / 60), $Drain)
$lbHost = if ($cur.targetHost) { $cur.targetHost } else { $cur.sIp }
Info "LB        : http://$lbHost`:$($cur.lbPort)$(if ($cur.lbOnG) { ' (이 PC · 배치 C′)' }) · S $($cur.sIp)$(if ($cur.s2Ip) { " · S2 $($cur.s2Ip)" }) · O http://$($cur.oIp):9090"
$st = Invoke-Tool @('status', '--manifest', $M)
if (-not $st.Json) { Abort "status 실패 — $(ToolMsg $st)" }
if ($st.Json.runs -and $st.Json.runs.hasRecord) { Abort "namespace $Ns 는 이미 발사했다(namespace 당 1회). 새로 띄울 것(발생기 켜기)" }
if (-not $st.Json.simulator.running) { Abort "발생기(simulator)가 떠 있지 않다 — 발생기 켜기 다시" }
if ($Mode -eq 'realtime' -and [int]$st.Json.running -lt $AgentsN) { Abort "agent $($st.Json.running)/$AgentsN 만 실행 중 — 발생기 켜기 다시(-Down 뒤)" }
Ok "발생기 실행 중 · agent $($st.Json.running)/$AgentsN (장비 $V 대)"
if ($DryRun) { Info "DryRun: run --manifest $M --mode $Mode --meta linkType=$($cur.link)$(if ($cur.evidence) { ' --evidence ' + $cur.evidence })"; Exit-Launcher 0 }
if (-not (Test-Tcp $lbHost ([int]$cur.lbPort))) { Abort "LB($lbHost`:$($cur.lbPort)) 에 연결 안 됨 — $(if ($cur.lbOnG) { '이 PC 의 LB(oht-genlb)가 떠 있는지 확인' } else { 'S 가 공유기에 있나(ping) 확인' })" }

New-Item -ItemType Directory -Force $script:LogDir | Out-Null
$script:Transcript = Join-Path $script:LogDir "$Ns-run.log"; Start-Transcript -Path $script:Transcript -Force | Out-Null

# ---- run -------------------------------------------------------------------------------
Step "발사 ($Mode)"
$runOut = Join-Path $script:LogDir "$Ns-run.json"; $runErr = Join-Path $script:LogDir "$Ns-run.err"
$a = @('-m', 'bench.multi_agent', 'run', '--manifest', $M, '--mode', $Mode, '--meta', "linkType=$($cur.link)")
if ($cur.evidence) { $a += @('--evidence', $cur.evidence) }
if ($cur.perAgent) { $a += @('--per-agent', $cur.perAgent) }
$proc = Start-Process -FilePath $script:Py -ArgumentList $a -WorkingDirectory $script:RepoRoot -NoNewWindow -PassThru -RedirectStandardOutput $runOut -RedirectStandardError $runErr
$null = $proc.Handle
$t0 = Get-Date
$expect = if ($Mode -eq 'realtime') { $Dur } else { 0 }
Info ("시작 {0:HH:mm:ss} · 생성 약 {1:N1}분 + 전송 대기 최대 {2:N1}분. 이 창을 닫으면 실험이 끊긴다" -f $t0, ($expect / 60), ($Drain / 60))
Info "관측 화면: http://$($cur.oIp):3000/d/oht-overview (01 한눈에) · /d/oht-agent (02 수집)"
$measureAfter = if ($Mode -eq 'realtime') { [math]::Min(60, [int]($Dur / 2)) } else { 0 }
$normal = $null; $obsDone = [bool]$cur.obsUp
while (-not $proc.HasExited) {
    Start-Sleep -Seconds 15
    if ($proc.HasExited) { break }
    $el = [int]((Get-Date) - $t0).TotalSeconds
    $st = Invoke-Tool @('status', '--manifest', $M)
    $up = if ($st.Json) { [int]$st.Json.running } else { 0 }
    $rs = if ($st.Json -and $st.Json.groups) { ($st.Json.groups | Measure-Object restarted -Sum).Sum } else { 0 }
    $oom = if ($st.Json -and $st.Json.groups) { ($st.Json.groups | Measure-Object oomKilled -Sum).Sum } else { 0 }
    Info ("{0,4}분 {1,2}초 경과 · agent {2}/{3} 실행 · 재시작 {4} · OOM {5}" -f [int][math]::Floor($el / 60), ($el % 60), $up, $AgentsN, $rs, $oom)
    if (-not $obsDone -and $up -gt 0) {
        # file 모드: 도구가 agent 를 띄운 뒤에야 그룹 네트워크가 생긴다 → 여기서 관측 에이전트를 올린다
        $obsDone = $true
        $S2 = Load-Settings; $S2.oIp = $cur.oIp; $S2.gLabel = $cur.gLabel
        Start-GObsAgent $Ns $S2 | Out-Null
    }
    if (-not $normal -and $up -ge $AgentsN -and $el -ge $measureAfter) {
        Info "부하 중 normal 측정 (약 20초)..."
        $r = Invoke-Tool @('measure', '--manifest', $M, '--label', 'normal', '--baseline', $cur.baseline)
        if ($r.Code -eq 0 -and $r.Json.perAgentBytes) { $normal = $r.Json; Ok ("normal: agent 1개당 {0:N1} MiB · VM 최고 {1:N2} GB" -f ($normal.perAgentBytes / 1MB), ($normal.vmUsedPeak / 1GB)) }
        else { Warn "normal 측정 실패 — $(ToolMsg $r)"; $normal = 'failed' }
    }
}
$proc.WaitForExit()
$t1 = Get-Date
$runRaw = (Get-Content $runOut -Raw -ErrorAction SilentlyContinue) + (Get-Content $runErr -Raw -ErrorAction SilentlyContinue)
$run = $null
if ($runRaw) { $i = $runRaw.IndexOf('{'); $j = $runRaw.LastIndexOf('}'); if ($i -ge 0 -and $j -gt $i) { try { $run = $runRaw.Substring($i, $j - $i + 1) | ConvertFrom-Json } catch { } } }
$state = if ($run.state) { $run.state } elseif ($run.error) { $run.error } else { 'unknown' }
$lines = $run.runner.progress.lines; $mb = $run.runner.progress.mb
if ($proc.ExitCode -eq 0 -and $state -eq 'finished') { Ok "run 끝 · state $state · integrity $($run.integrity) · $lines 줄 · $mb MB" }
else { Warn "run exit $($proc.ExitCode) · state $state · integrity $($run.integrity)"; if ($run.message) { Warn $run.message }; Info "원문: $runOut" }

# ---- O 쪽 유입 확인(관측기 계정이 이 PC 에 있을 때만) -------------------------------------
Step "관측기(O)에서 본 결과"
$q = Invoke-PromQuery $cur.oIp "sum(increase(oht_lb_http_requests_total{route='ingest',status=~'2..'}[1h]))"
if ($null -ne $q) {
    $acc = if ($q.Count) { [math]::Round([double]$q[0].value[1]) } else { 0 }
    $rej = Invoke-PromQuery $cur.oIp "sum(increase(oht_lb_http_requests_total{route='ingest',status!~'2..'}[1h]))"
    $rejN = if ($rej -and $rej.Count) { [math]::Round([double]$rej[0].value[1]) } else { 0 }
    $rec = Invoke-PromQuery $cur.oIp 'sum(increase(oht_ingest_records_total[1h]))'
    $recN = if ($rec -and $rec.Count) { [math]::Round([double]$rec[0].value[1]) } else { 0 }
    if ($acc -gt 0) { Ok "최근 1시간 S LB 수집 2xx $acc 건 · 그 외 $rejN 건 · ingest 수락 레코드 $recN" } else { Warn "최근 1시간 S LB 에 성공한 수집 요청이 0건 — 로그가 S 에 닿지 않았다(G agent 로그 · S 방화벽 · targetHost)" }
} else { Info "O 계정 파일이 이 PC 에 없어 생략(대시보드 03 입구에서 확인)" }

# ---- source manifest -----------------------------------------------------------------------
Step "source manifest"
$smPath = $null
if ($cur.continuous) { Info "연속 발생 — 발생기가 1시간 지난 파일을 지워 source-manifest 를 만들지 않는다(대조 없음)" }
elseif ($state -in 'finished', 'stopped', 'failed') {
    $r = Invoke-Tool @('source-manifest', '--manifest', $M)
    if ($r.Json -and $r.Json.path) {
        $smPath = $r.Json.path
        $sc = $r.Json.summaryCheck
        if ($r.Code -eq 0) { Ok "$($r.Json.totals.lines) 줄 · 이상 항목 $($r.Json.hasUnexpectedItems) · 요약 대조 $($sc.status)" }
        else { Warn ("source-manifest 는 만들어졌지만 요약 대조 {0}({1}) — 발생기 요약 {2}줄 vs 파일 {3}줄. S 의 verify 결과와 함께 QA-915 담당에게" -f $sc.status, $sc.reason, $sc.summaryTotal, $sc.fileTotal) }
        Info $smPath
    } else { Warn "source-manifest 실패 — $(ToolMsg $r)" }
} else { Warn "run 이 끝나지 않아 건너뜀 (state $state)" }

# ---- 관측기 기록 보관(archive_experiment) ---------------------------------------------------
$archive = ''
if ($S.archiveAfter) {
    Step "관측기 기록 보관 (bench/obs/archive_experiment.py)"
    if (Test-Path $script:ObsEnvPath) {
        $startIso = $t0.AddMinutes(-2).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'); $endIso = $t1.AddMinutes(1).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
        $note = "$Ns · $V 대 · $Mode · S $($cur.sIp) · link $($cur.link) · state $state"
        $out = & $script:Py -X utf8 -I bench/obs/archive_experiment.py --start $startIso --end $endIso --label $Ns --note $note --prometheus "http://$($cur.oIp):9090" --grafana "http://$($cur.oIp):3000" 2>&1 | ForEach-Object { "$_" }
        $archCode = $LASTEXITCODE
        $out | Select-Object -Last 4 | ForEach-Object { Info $_ }
        $m = $out | Select-String '^archive: (.+)$' | Select-Object -First 1
        $done = $out | Select-String '^\s*done:' | Select-Object -First 1
        if ($m) { $archive = $m.Matches[0].Groups[1].Value }
        if ($m -and $done -and $archCode -eq 0) { Ok "보관: $archive (README.md 부터)" }
        elseif ($m -and $done) { Warn "보관은 끝났지만 일부 지표 실패(exit $archCode) — $archive\manifest.json 의 windows[].errors. 다시: python bench/obs/archive_experiment.py --archive `"$archive`" --start $startIso --end $endIso" }
        elseif ($m) { Warn "보관이 중간에 끊김(exit $archCode) — 다시: python bench/obs/archive_experiment.py --archive `"$archive`" --start $startIso --end $endIso --label $Ns" }
        else { Warn "보관 실패 — 위 출력 확인" }
    } else { Info "infra/observability/.env 가 이 PC 에 없어 생략(O PC 에서 archive_experiment.py --start $($t0.ToUniversalTime().ToString('s'))Z 로)" }
}

if ($S.stopAfter) {
    $r = Invoke-Tool @('stop', '--manifest', $M, '--simulator'); Stop-GObsAgent $Ns
    if ($r.Code -eq 0) { Ok "이번 실험 컨테이너 정지" } else { Warn "정지 실패 — $(ToolMsg $r)" }
}

# ---- 기록 ---------------------------------------------------------------------------------
$perAgent = if ($normal -and $normal -ne 'failed') { [math]::Round($normal.perAgentBytes / 1MB, 1) } else { '' }
$vmPeak = if ($normal -and $normal -ne 'failed') { [math]::Round($normal.vmUsedPeak / 1GB, 2) } else { '' }
$row = [pscustomobject][ordered]@{
    '시작' = $t0.ToString('yyyy-MM-dd HH:mm'); 'namespace' = $Ns; '대수' = $V; '모드' = $Mode; '생성초' = $Dur; '대기초' = $Drain; '프로파일' = $cur.profile
    '링크' = $cur.link; 'S' = "$($cur.sIp):$($cur.lbPort)"; '상태' = $state; '무결성' = $run.integrity; '줄수' = $lines; 'MB' = $mb
    'agent1개MiB' = $perAgent; 'VM최고GB' = $vmPeak; 'runId' = $run.runId; 'sourceManifest' = $smPath; '관측기록' = $archive
}
$row | Export-Csv -Path $script:CsvPath -Append -NoTypeInformation -Encoding UTF8
Clear-State

# ---- 발생 볼륨(QA-916) — 기록을 다 남긴 뒤에 묻는다 ----------------------------------------
if ($cur.runsStorage -eq 'volume') {
    Step "발생 볼륨 qa915-a-$Ns-runs"
    if (-not $smPath) { Info "source-manifest 가 없어 남겨 둔다(대조 전에는 지우지 않는다)" }
    else {
        $ans = switch ($RunsVolume) { 'keep' { 'n' } 'remove' { 'y' } default { Read-Host "  발생 볼륨을 지울까요? 이번 실험 컨테이너를 정지 · 삭제한다(source-manifest · 기록은 남음) [y/N]" } }
        if ($ans -match '^[Yy]') {
            if (-not $S.stopAfter) { Invoke-Tool @('stop', '--manifest', $M, '--simulator') | Out-Null; Stop-GObsAgent $Ns }
            $r = Invoke-Tool @('runs-volume', 'remove', '--manifest', $M)
            if ($r.Code -eq 0) { Ok "발생 볼륨 삭제 (컨테이너 $($r.Json.containersRemoved)개 정리)" } else { Warn "삭제 실패 — $(ToolMsg $r)" }
        } else { Info "남겨 둠. 나중에: python -m bench.multi_agent runs-volume remove --manifest $M" }
    }
}
# ---- 실험 AI 루프(bench/ai_loop, CHORE-1114) — 계획을 먹여 연 회차가 있을 때만 -----------------
# `python bench/ai_loop/loop.py start --plan <계획.md>` 로 회차를 열어 뒀으면 수집 → 증거 묶음 → AI 분석 → 검증 → 제안서 게시까지 잇는다.
# 열린 회차가 없으면 아무것도 하지 않는다. 끄기: $env:OHT_KIT_AI_LOOP = '0'. 실패해도 실험 기록에는 영향이 없다(경고만).
if ($archive -and $env:OHT_KIT_AI_LOOP -ne '0' -and (Test-Path (Join-Path $script:RepoRoot 'data\ai-loop\current.json'))) {
    Step "실험 AI 루프 (bench/ai_loop/loop.py after-run)"
    $loopOut = & $script:Py -X utf8 bench/ai_loop/loop.py after-run --run $runOut --archive $archive 2>&1 | ForEach-Object { "$_" }
    $loopCode = $LASTEXITCODE
    $loopOut | Select-Object -Last 8 | ForEach-Object { Info $_ }
    if ($loopCode -eq 0) { Ok "AI 루프 끝 — 실험 폴더의 '결과-및-제안' 문서를 검토해 다음 계획을 쓴다" }
    else { Warn "AI 루프가 끝까지 가지 못함(exit $loopCode) — 이어서: python bench/ai_loop/loop.py run" }
}

Step "끝"
Info "기록: $($script:CsvPath)"
if ($smPath) { Info "S 로 옮길 파일(USB · 공유 폴더, data/scratch/QA-915/$Ns/ 아래로): $smPath"; Info "S 에서 verify 할 때 --timeout $Drain" }
Info "다음 실험은 '발생기 켜기'부터(새 namespace). 그때 이번 실험의 컨테이너 · 볼륨 · 발생 파일을 자동으로 지운다(source-manifest · 기록은 남김, autoCleanup)."
Exit-Launcher 0
