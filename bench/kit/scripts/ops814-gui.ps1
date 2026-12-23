# OPS-814 발생기(G) 실험 설정 창 — 값을 고르고 버튼을 누른다. 바탕화면(부하테스트용)의 "OHT 실험.cmd" 로 연다.
# 버튼: 관측기 켜기(ops814-o-up) · 발생기 켜기(ops814-g-up, 발사 안 함) · 실험 시작(ops814-run, 발사) · 발생 정지 · 발생기 내리기 · 연결 확인 · 설정 저장 · 실험 기록 · 결과 폴더
# 서버 PC 원클릭(6대 표준): S1 · S2 켜기(ops814-s-up -Shard -Api) · D 켜기(ops814-d-up) · LB 켜기(ops814-lb-up) · 각 내리기
# 값은 ops814-settings.json 에 저장된다(메모장으로 고쳐도 됨).
param([switch]$SelfTest)
. "$PSScriptRoot\ops814-common.ps1"

Add-Type -AssemblyName System.Windows.Forms, System.Drawing
[System.Windows.Forms.Application]::EnableVisualStyles()

$RunScript = Join-Path $PSScriptRoot 'ops814-run.ps1'
$GUpScript = Join-Path $PSScriptRoot 'ops814-g-up.ps1'
$OUpScript = Join-Path $PSScriptRoot 'ops814-o-up.ps1'
$CheckScript = Join-Path $PSScriptRoot 'ops814-g-check.ps1'
$ArchiveScript = Join-Path $PSScriptRoot 'ops814-archive.ps1'
$S = Load-Settings

$font = New-Object System.Drawing.Font('Malgun Gothic', 10)
$form = New-Object System.Windows.Forms.Form
$form.Text = 'OHT 부하 실험 — O 관측기 · G 발생기'
$form.Font = $font; $form.StartPosition = 'CenterScreen'; $form.AutoSize = $true; $form.AutoSizeMode = 'GrowAndShrink'
$form.FormBorderStyle = 'FixedDialog'; $form.MaximizeBox = $false

$grid = New-Object System.Windows.Forms.TableLayoutPanel
$grid.ColumnCount = 2; $grid.AutoSize = $true; $grid.Padding = New-Object System.Windows.Forms.Padding(14)
$grid.ColumnStyles.Add((New-Object System.Windows.Forms.ColumnStyle('AutoSize'))) | Out-Null
$grid.ColumnStyles.Add((New-Object System.Windows.Forms.ColumnStyle('AutoSize'))) | Out-Null
$form.Controls.Add($grid)

function Add-Row([string]$label, $control) {
    $l = New-Object System.Windows.Forms.Label; $l.Text = $label; $l.AutoSize = $true; $l.Anchor = 'Left'
    $l.Margin = New-Object System.Windows.Forms.Padding(0, 8, 12, 4); $grid.Controls.Add($l)
    $control.Margin = New-Object System.Windows.Forms.Padding(0, 4, 0, 4); $grid.Controls.Add($control)
}
function New-Num([int]$min, [int]$max, [int]$value, [int]$step = 1) {
    $n = New-Object System.Windows.Forms.NumericUpDown; $n.Minimum = $min; $n.Maximum = $max; $n.Increment = $step; $n.Width = 110; $n.ThousandsSeparator = $true
    $n.Value = [math]::Min($max, [math]::Max($min, $value)); return $n
}
function New-Combo($items, [int]$index) {
    $c = New-Object System.Windows.Forms.ComboBox; $c.DropDownStyle = 'DropDownList'; $c.Width = 330
    foreach ($i in $items) { $c.Items.Add($i) | Out-Null }; $c.SelectedIndex = [math]::Max(0, $index); return $c
}
function New-Flow { $f = New-Object System.Windows.Forms.FlowLayoutPanel; $f.AutoSize = $true; $f.WrapContents = $false; return $f }

$numV = New-Num 1 9999 ([int]$S.vehicles)
$rowV = New-Flow; $rowV.Controls.Add($numV)
foreach ($p in 3, 10, 100, 500, 1000, 2000, 5000) {
    $b = New-Object System.Windows.Forms.Button; $b.Text = "$p"; $b.Width = 50; $b.Height = 28; $b.Tag = $p
    $b.Add_Click({ param($sender, $e) $numV.Value = [int]$sender.Tag }); $rowV.Controls.Add($b)
}
Add-Row '차량 대수' $rowV
$numDpa = New-Num 1 500 ([int]$S.devicesPerAgent) 10
$lblDpa = New-Object System.Windows.Forms.Label; $lblDpa.AutoSize = $true; $lblDpa.Margin = New-Object System.Windows.Forms.Padding(8, 6, 0, 0)
$chkGz = New-Object System.Windows.Forms.CheckBox; $chkGz.Text = 'gzip 압축'; $chkGz.AutoSize = $true; $chkGz.Checked = ([string]$S.agentCompress -eq 'gzip')
$chkGz.Margin = New-Object System.Windows.Forms.Padding(12, 4, 0, 0)
$rowDpa = New-Flow; $rowDpa.Controls.Add($numDpa); $rowDpa.Controls.Add($lblDpa); $rowDpa.Controls.Add($chkGz)
Add-Row '장비/agent (1=장비별)' $rowDpa
$generators = @('rust', 'python')
$genIdx = [array]::IndexOf($generators, [string]$S.generator); if ($genIdx -lt 0) { $genIdx = 0 }
$cmbGen = New-Combo @('rust — data\ohtsim-rs\bin\ohtsim-linux (이식판 · 빠름)', 'python — data\oht-log-simulator\ohtsim.pyz (원본)') $genIdx
Add-Row '발생기' $cmbGen
# 2026-11-12: 맵 모드(레일 맵 위 차량, 관제 지도용)를 창에서 고른다. 기본 켬.
$chkMap = New-Object System.Windows.Forms.CheckBox; $chkMap.Text = '맵 모드 — 레일 맵 위에서 차량 이동(관제 지도용, 기본 켬)'; $chkMap.AutoSize = $true
$chkMap.Checked = ("$($S.useMap)".Trim() -match '^(?i:true|1|yes|on)$'); Add-Row '' $chkMap
$numWk = New-Num 0 64 ([int]$S.simWorkers)
$lblWk = New-Object System.Windows.Forms.Label; $lblWk.AutoSize = $true; $lblWk.Margin = New-Object System.Windows.Forms.Padding(8, 6, 0, 0); $lblWk.Text = '0 = 자동(코어 수) · 1 = 예전 방식(약 350대까지 실시간)'
$rowWk = New-Flow; $rowWk.Controls.Add($numWk); $rowWk.Controls.Add($lblWk); Add-Row '발생기 프로세스' $rowWk
$storages = @('volume', 'bind')
$cmbRuns = New-Combo @('volume — Docker 볼륨 (빠름, 이 PC 실시간 약 7,000대)', 'bind — Windows 폴더 (예전, 실시간 약 2,000대)') ([array]::IndexOf($storages, [string]$S.runsStorage))
Add-Row '발생 폴더' $cmbRuns
$txtPrefix = New-Object System.Windows.Forms.TextBox; $txtPrefix.Text = [string]$S.devicePrefix; $txtPrefix.Width = 90
$lblSeed = New-Object System.Windows.Forms.Label; $lblSeed.Text = '  seed'; $lblSeed.AutoSize = $true; $lblSeed.Margin = New-Object System.Windows.Forms.Padding(8, 6, 4, 0)
$numSeed = New-Num 0 2147483647 ([int]$S.seed); $numSeed.ThousandsSeparator = $false
$lblPrefix = New-Object System.Windows.Forms.Label; $lblPrefix.AutoSize = $true; $lblPrefix.Margin = New-Object System.Windows.Forms.Padding(8, 6, 0, 0); $lblPrefix.Text = '발생기 여러 대면 PC 마다 다르게'
$rowPrefix = New-Flow; $rowPrefix.Controls.Add($txtPrefix); $rowPrefix.Controls.Add($lblSeed); $rowPrefix.Controls.Add($numSeed); $rowPrefix.Controls.Add($lblPrefix)
Add-Row '장비 ID 접두어' $rowPrefix
$modes = @('realtime', 'file')
$cmbMode = New-Combo @('realtime — 실시간 부하 (agent 먼저, 1초=1초)', 'file — 한꺼번에 생성 후 전송 (완결성 확인)') ([array]::IndexOf($modes, [string]$S.mode))
Add-Row '모드' $cmbMode
$numDur = New-Num 10 21600 ([int]$S.durationSec) 60
$lblDur = New-Object System.Windows.Forms.Label; $lblDur.AutoSize = $true; $lblDur.Margin = New-Object System.Windows.Forms.Padding(8, 6, 0, 0)
# 2026-11-12 연속 발생: 체크하면 생성 시간 없이 '발생 정지' 를 누를 때까지(최대 6시간) 발생한다. 1시간 지난 발생 파일은 지운다(대조 없음).
$chkCont = New-Object System.Windows.Forms.CheckBox; $chkCont.Text = "연속 (시간 없이, '발생 정지' 까지)"; $chkCont.AutoSize = $true; $chkCont.Margin = New-Object System.Windows.Forms.Padding(12, 4, 0, 0)
$chkCont.Checked = ("$($S.continuous)".Trim() -match '^(?i:true|1|yes|on)$')
$rowDur = New-Flow; $rowDur.Controls.Add($numDur); $rowDur.Controls.Add($lblDur); $rowDur.Controls.Add($chkCont); Add-Row '생성 시간(초)' $rowDur
$numDrain = New-Num 1 86400 ([int]$S.drainTimeoutSec) 60
$lblDrain = New-Object System.Windows.Forms.Label; $lblDrain.AutoSize = $true; $lblDrain.Margin = New-Object System.Windows.Forms.Padding(8, 6, 0, 0)
$rowDrain = New-Flow; $rowDrain.Controls.Add($numDrain); $rowDrain.Controls.Add($lblDrain); Add-Row '전송 대기 상한(초)' $rowDrain
$profiles = @('peak', 'daily', 'idle')
$cmbProfile = New-Combo @('peak — 바쁜 시간대', 'daily — 하루 평균', 'idle — 한가한 시간대') ([array]::IndexOf($profiles, [string]$S.profile))
Add-Row '프로파일' $cmbProfile
$txtIp = New-Object System.Windows.Forms.TextBox; $txtIp.Text = [string]$S.sIp; $txtIp.Width = 140
$numPort = New-Num 1 65535 ([int]$S.lbPort); $numPort.ThousandsSeparator = $false
$rowS = New-Flow; $rowS.Controls.Add($txtIp)
$colon = New-Object System.Windows.Forms.Label; $colon.Text = ':'; $colon.AutoSize = $true; $colon.Margin = New-Object System.Windows.Forms.Padding(4, 6, 4, 0)
$rowS.Controls.Add($colon); $rowS.Controls.Add($numPort); Add-Row 'S 서버 IP : LB 포트' $rowS
# OPS-817 배치 C′(결정 0038): LB 를 이 PC(G)에 두면 위 S IP 는 S1 의 ingest(18080) 주소, 아래 S2 는 두 번째 서버. 비우면 S1 한 대(1S 기준선).
$chkLbG = New-Object System.Windows.Forms.CheckBox; $chkLbG.Text = 'LB 를 이 PC(G)에 둔다 — 배치 C′, S1 = S2 대칭'; $chkLbG.AutoSize = $true; $chkLbG.Checked = [bool]$S.lbOnG
$txtS2Ip = New-Object System.Windows.Forms.TextBox; $txtS2Ip.Text = [string]$S.s2Ip; $txtS2Ip.Width = 140
$lblS2 = New-Object System.Windows.Forms.Label; $lblS2.Text = '  S2 IP (비우면 S1 만 = 1S 기준선)'; $lblS2.AutoSize = $true; $lblS2.Margin = New-Object System.Windows.Forms.Padding(8, 6, 4, 0)
$rowLb = New-Flow; $rowLb.Controls.Add($chkLbG); $rowLb.Controls.Add($lblS2); $rowLb.Controls.Add($txtS2Ip); Add-Row 'LB 위치' $rowLb
$txtOIp = New-Object System.Windows.Forms.TextBox; $txtOIp.Text = [string]$S.oIp; $txtOIp.Width = 140
$txtGLabel = New-Object System.Windows.Forms.TextBox; $txtGLabel.Text = [string]$S.gLabel; $txtGLabel.Width = 90
$lblG = New-Object System.Windows.Forms.Label; $lblG.Text = '  이 발생기 host 라벨'; $lblG.AutoSize = $true; $lblG.Margin = New-Object System.Windows.Forms.Padding(8, 6, 4, 0)
$rowO = New-Flow; $rowO.Controls.Add($txtOIp); $rowO.Controls.Add($lblG); $rowO.Controls.Add($txtGLabel); Add-Row 'O 관측기 IP' $rowO
$links = @('auto', 'wired', 'wifi')
$cmbLink = New-Combo @('auto — 지금 연결에서 자동', 'wired — 유선', 'wifi — 무선') ([array]::IndexOf($links, [string]$S.linkType))
Add-Row '연결 기록' $cmbLink
$chkStop = New-Object System.Windows.Forms.CheckBox; $chkStop.Text = '발생기 켤 때 떠 있는 이전 실험 자동 정지'; $chkStop.AutoSize = $true; $chkStop.Checked = [bool]$S.stopOthers; Add-Row '' $chkStop
$chkAfter = New-Object System.Windows.Forms.CheckBox; $chkAfter.Text = '발사 끝나면 이번 실험 컨테이너 정지'; $chkAfter.AutoSize = $true; $chkAfter.Checked = [bool]$S.stopAfter; Add-Row '' $chkAfter
$chkArch = New-Object System.Windows.Forms.CheckBox; $chkArch.Text = '발사 끝나면 관측기 기록 보관(archive_experiment, O 와 같은 PC 일 때)'; $chkArch.AutoSize = $true; $chkArch.Checked = [bool]$S.archiveAfter; Add-Row '' $chkArch

$lblEst = New-Object System.Windows.Forms.Label; $lblEst.AutoSize = $true; $lblEst.ForeColor = [System.Drawing.Color]::DimGray
$lblEst.Margin = New-Object System.Windows.Forms.Padding(0, 10, 0, 6); $grid.Controls.Add($lblEst); $grid.SetColumnSpan($lblEst, 2)
$lblCur = New-Object System.Windows.Forms.Label; $lblCur.AutoSize = $true; $lblCur.ForeColor = [System.Drawing.Color]::DarkGreen
$lblCur.Margin = New-Object System.Windows.Forms.Padding(0, 0, 0, 6); $grid.Controls.Add($lblCur); $grid.SetColumnSpan($lblCur, 2)

function Update-Est {
    $v = [int]$numV.Value; $d = [int]$numDur.Value; $w = [int]$numDrain.Value; $dpa = [int]$numDpa.Value
    $agents = [int][math]::Ceiling($v / $dpa)
    $lblDpa.Text = '→ agent {0}개' -f $agents
    $lblDur.Text = '= {0:N1}분' -f ($d / 60); $lblDrain.Text = '= {0:N1}분' -f ($w / 60)
    $numDur.Enabled = -not $chkCont.Checked
    if ($chkCont.Checked) { $d = 3600; $lblDur.Text = '= 연속' }   # 아래 예상은 1시간 기준(지난 파일은 지우므로 디스크는 약 1~2시간치)
    $lines = 45 * $v * $d   # 예상 생성량 안내용 가정값
    $gen = if ($chkCont.Checked) { "연속 생성('발생 정지' 까지, 최대 6시간) · 1시간당" } elseif ($cmbMode.SelectedIndex -eq 0) { '생성 {0:N1}분' -f ($d / 60) } else { '생성 수 초' }
    $lblEst.Text = ('예상: {0} + 전송 대기 최대 {1:N1}분 · 로그 약 {2:N0}줄 / {3:N0} MB (peak 기준)' -f $gen, ($w / 60), $lines, ($lines * 272 / 1MB))
    $warn = @()
    if ($dpa -eq 1 -and $v -gt 2000) { $warn += '장비별 agent(1)는 2,000대까지 — 장비/agent 를 늘릴 것' }
    if ($agents -gt 10) { $warn += 'agent 10개 초과: 같은 장비/agent 로 잰 normal 기록을 근거로 씀(묶음은 없으면 운영자 값)' }
    if ($v -gt 100 -and $cmbLink.SelectedIndex -ne 1) { $warn += '100대 초과는 유선 권장' }
    if ($cmbRuns.SelectedIndex -eq 1 -and $v -gt 2000 -and $cmbMode.SelectedIndex -eq 0) { $warn += 'Windows 폴더(bind)는 실시간 약 2,000대를 넘으면 밀린다 — 발생 폴더 volume 권장' }
    if ($cmbRuns.SelectedIndex -eq 0) { $warn += '이전 실험의 컨테이너 · 볼륨은 다음 발생기 켜기 때 자동 정리(source-manifest 있는 것)' }
    if ($chkLbG.Checked) { $warn += $(if ($txtS2Ip.Text.Trim()) { "LB 는 이 PC: 발생기 → 자기 IP:$([int]$numPort.Value) → S1 $($txtIp.Text.Trim()):$([int]$S.ingestPort) · S2 $($txtS2Ip.Text.Trim()):$([int]$S.ingestPort)" } else { "LB 는 이 PC, S2 비어 있음 → S1 한 대(1S 기준선)" }) }
    if ($chkCont.Checked -and $cmbMode.SelectedIndex -ne 0) { $warn += '연속은 realtime 모드에서만 — 모드를 realtime 으로' }
    if ($chkCont.Checked) { $warn += '연속: 1시간 지난 발생 파일은 지우고 대조(verify)는 하지 않는다' }
    if ($warn) { $lblEst.Text += "`n" + ($warn -join ' · ') }
    $cur = Load-State
    $lblCur.Text = if ($cur) { "띄워 둔 발생기: $($cur.namespace) ($($cur.vehicles)대 · $($cur.mode) · $($cur.startedAt)) → '실험 시작'으로 발사" } else { "띄워 둔 발생기 없음 → 먼저 '발생기 켜기'" }
}
foreach ($c in $numV, $numDur, $numDrain, $numDpa) { $c.Add_ValueChanged({ Update-Est }) }
foreach ($c in $cmbMode, $cmbLink, $cmbRuns) { $c.Add_SelectedIndexChanged({ Update-Est }) }
$chkLbG.Add_CheckedChanged({ Update-Est }); $txtS2Ip.Add_TextChanged({ Update-Est }); $chkCont.Add_CheckedChanged({ Update-Est })

function Save-FromForm {
    # 창에 칸이 없는 키는 저장 직전에 파일에서 다시 읽는다. 11-09: 창이 켜질 때 읽은 값으로 파일 전체를 덮어써서, 창이 뜬 뒤 파일에 넣은 memThresholdPct 가 매 버튼마다 지워졌다.
    $cur = Load-Settings
    $o = [ordered]@{
        vehicles = [int]$numV.Value; mode = $modes[$cmbMode.SelectedIndex]; durationSec = [int]$numDur.Value; drainTimeoutSec = [int]$numDrain.Value
        profile = $profiles[$cmbProfile.SelectedIndex]; sIp = $txtIp.Text.Trim(); lbPort = [int]$numPort.Value; oIp = $txtOIp.Text.Trim(); gLabel = $txtGLabel.Text.Trim()
        linkType = $links[$cmbLink.SelectedIndex]; stopOthers = $chkStop.Checked; stopAfter = $chkAfter.Checked; archiveAfter = $chkArch.Checked
        devicesPerAgent = [int]$numDpa.Value; agentCompress = $(if ($chkGz.Checked) { 'gzip' } else { '' }); simWorkers = [int]$numWk.Value
        runsStorage = $storages[$cmbRuns.SelectedIndex]; devicePrefix = $txtPrefix.Text.Trim(); seed = [int]$numSeed.Value
        generator = $generators[$cmbGen.SelectedIndex]; continuous = $chkCont.Checked
        lbOnG = $chkLbG.Checked; s2Ip = $txtS2Ip.Text.Trim(); ingestPort = [int]$S.ingestPort; apiPort = [int]$S.apiPort
        memThresholdPct = $(if ([int]$cur.memThresholdPct -ge 1) { [int]$cur.memThresholdPct } else { 70 })      # 창에 칸 없음 · 파일 값 유지(기본 70 · 100 = 끄기)
        useMap = $chkMap.Checked                                                                               # 맵 모드(기본 켬)
    }
    Save-Settings $o; return $o
}
function Open-Ps([string]$file, [string[]]$extra = @()) {
    $argList = @('-NoExit', '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "`"$file`"") + $extra
    Start-Process powershell -WorkingDirectory $script:RepoRoot -ArgumentList $argList
}
function Valid-Ip([string]$t) { return ($t -match '^\d{1,3}(\.\d{1,3}){3}$') }

# 지표 저장 — 실험기록.csv 에서 구간 후보를 만든다(최근 순). 끝 = 지금과 (시작 + 생성 + 전송 대기 + 10분) 중 이른 쪽.
function Get-ArchiveChoices {
    $now = Get-Date
    $rows = @()
    if (Test-Path $script:CsvPath) { try { $rows = @(Import-Csv $script:CsvPath -Encoding UTF8) } catch { } }
    [array]::Reverse($rows)
    $out = @()
    foreach ($r in ($rows | Select-Object -First 30)) {
        try {
            $st = [datetime]$r.'시작'
            $en = $st.AddSeconds([int]$r.'생성초' + [int]$r.'대기초' + 600)
            if ($en -gt $now) { $en = $now }
            $out += [pscustomobject]@{ Text = "$($r.namespace) · $($r.'대수')대 · $($r.'시작')"; Label = $r.namespace; Start = $st.AddMinutes(-2); End = $en }
        } catch { }
    }
    $out += [pscustomobject]@{ Text = '직접 입력 (기본: 최근 1시간)'; Label = 'manual'; Start = $now.AddHours(-1); End = $now }
    return $out
}
# 대화상자 상태. 이벤트 처리기는 나중에 불리므로 지역 변수가 아니라 스크립트 범위에 둔다.
$script:Arc = @{}
$script:ArcFormat = 'yyyy-MM-dd HH:mm:ss'
$script:ArcApply = {
    $c = $script:Arc.Choices[$script:Arc.Combo.SelectedIndex]
    $script:Arc.Start.Text = $c.Start.ToString($script:ArcFormat)
    $script:Arc.End.Text = $c.End.ToString($script:ArcFormat)
}
$script:ArcFolder = {
    $dir = Join-Path $script:RepoRoot 'data\obs-archive'
    New-Item -ItemType Directory -Force $dir | Out-Null
    Start-Process explorer.exe $dir
}
$script:ArcSave = {
    $a = [datetime]::MinValue; $b = [datetime]::MinValue
    if (-not [datetime]::TryParse($script:Arc.Start.Text, [ref]$a) -or -not [datetime]::TryParse($script:Arc.End.Text, [ref]$b) -or $b -le $a) {
        [System.Windows.Forms.MessageBox]::Show("시작 · 끝을 $($script:ArcFormat) 형식으로, 시작이 끝보다 앞서게 넣어 주세요.") | Out-Null
        return
    }
    $iso = 'yyyy-MM-ddTHH:mm:ss'
    $x = @('-Start', $a.ToString($iso), '-End', $b.ToString($iso), '-Label', $script:Arc.Choices[$script:Arc.Combo.SelectedIndex].Label, '-OIp', $txtOIp.Text.Trim())
    if ($script:Arc.OpenFolder.Checked) { $x += '-OpenFolder' }
    if ($script:Arc.Zip.Checked) { $x += '-Zip' }
    if ($SelfTest) { Write-Output "archive save args: $($x -join ' ')"; return }
    Open-Ps $ArchiveScript $x
    $script:Arc.Dialog.Close()
}
function New-ArchiveDialog {
    $script:Arc.Choices = @(Get-ArchiveChoices)
    $d = New-Object System.Windows.Forms.Form
    $d.Text = '지표 저장 — 관측기에서 받아 data\obs-archive\ 에 보관'; $d.Font = $font; $d.StartPosition = 'CenterParent'
    $d.AutoSize = $true; $d.AutoSizeMode = 'GrowAndShrink'; $d.FormBorderStyle = 'FixedDialog'; $d.MaximizeBox = $false; $d.MinimizeBox = $false
    $t = New-Object System.Windows.Forms.TableLayoutPanel; $t.ColumnCount = 2; $t.AutoSize = $true; $t.Padding = New-Object System.Windows.Forms.Padding(14); $d.Controls.Add($t)
    $rows = @()
    $cmb = New-Combo @($script:Arc.Choices | ForEach-Object { $_.Text }) 0; $cmb.Width = 420; $rows += ,@('실험', $cmb)
    $txtS = New-Object System.Windows.Forms.TextBox; $txtS.Width = 180; $rows += ,@('시작 (이 PC 시각)', $txtS)
    $txtE = New-Object System.Windows.Forms.TextBox; $txtE.Width = 180; $rows += ,@('끝 (이 PC 시각)', $txtE)
    $lblO = New-Object System.Windows.Forms.Label; $lblO.AutoSize = $true; $lblO.Text = "http://$($txtOIp.Text.Trim()):9090 (설정 창의 O 관측기 IP)"; $rows += ,@('관측기', $lblO)
    $chkOpen = New-Object System.Windows.Forms.CheckBox; $chkOpen.Text = '끝나면 보관 폴더 열기'; $chkOpen.AutoSize = $true; $chkOpen.Checked = $true; $rows += ,@('', $chkOpen)
    $chkZip = New-Object System.Windows.Forms.CheckBox; $chkZip.Text = 'zip 파일도 만들기(다른 사람에게 전달용)'; $chkZip.AutoSize = $true; $chkZip.Checked = $true; $rows += ,@('', $chkZip)
    foreach ($r in $rows) {
        $l = New-Object System.Windows.Forms.Label; $l.Text = $r[0]; $l.AutoSize = $true; $l.Margin = New-Object System.Windows.Forms.Padding(0, 8, 12, 4); $t.Controls.Add($l)
        $r[1].Margin = New-Object System.Windows.Forms.Padding(0, 4, 0, 4); $t.Controls.Add($r[1])
    }
    $bSave = New-Object System.Windows.Forms.Button; $bSave.Text = '저장'; $bSave.Width = 90; $bSave.Height = 32; $bSave.Add_Click($script:ArcSave)
    $bFolder = New-Object System.Windows.Forms.Button; $bFolder.Text = '보관 폴더 열기'; $bFolder.Width = 130; $bFolder.Height = 32; $bFolder.Add_Click($script:ArcFolder)
    $bClose = New-Object System.Windows.Forms.Button; $bClose.Text = '닫기'; $bClose.Width = 90; $bClose.Height = 32; $bClose.DialogResult = 'Cancel'
    $row = New-Flow; $row.Controls.Add($bSave); $row.Controls.Add($bFolder); $row.Controls.Add($bClose)
    $t.Controls.Add($row); $t.SetColumnSpan($row, 2)
    $d.AcceptButton = $bSave; $d.CancelButton = $bClose
    $script:Arc.Dialog = $d; $script:Arc.Combo = $cmb; $script:Arc.Start = $txtS; $script:Arc.End = $txtE; $script:Arc.OpenFolder = $chkOpen; $script:Arc.Zip = $chkZip
    $cmb.Add_SelectedIndexChanged($script:ArcApply)
    & $script:ArcApply
    return $d
}
function Show-ArchiveDialog { $d = New-ArchiveDialog; [void]$d.ShowDialog($form); $d.Dispose() }

$buttons = New-Object System.Windows.Forms.FlowLayoutPanel; $buttons.AutoSize = $true; $buttons.WrapContents = $true; $buttons.Width = 560
$buttons.Margin = New-Object System.Windows.Forms.Padding(0, 8, 0, 0)
function New-Btn([string]$text, [int]$w, $onClick) {
    $b = New-Object System.Windows.Forms.Button; $b.Text = $text; $b.Width = $w; $b.Height = 34; $b.Add_Click($onClick); $buttons.Controls.Add($b); return $b
}
New-Btn '① 관측기 켜기' 120 { Save-FromForm | Out-Null; Open-Ps $OUpScript } | Out-Null
$btnGUp = New-Btn '② 발생기 켜기' 120 {
    if (-not (Valid-Ip $txtIp.Text.Trim()) -or -not (Valid-Ip $txtOIp.Text.Trim())) { [System.Windows.Forms.MessageBox]::Show('S · O IP 형식이 아닙니다.') | Out-Null; return }
    if ($chkLbG.Checked -and $txtS2Ip.Text.Trim() -and -not (Valid-Ip $txtS2Ip.Text.Trim())) { [System.Windows.Forms.MessageBox]::Show('S2 IP 형식이 아닙니다(비우면 S1 한 대).') | Out-Null; return }
    $o = Save-FromForm
    $lbText = if ($o.lbOnG) { "LB 이 PC:{0} → S1 {1}:{2}{3}" -f $o.lbPort, $o.sIp, $o.ingestPort, $(if ($o.s2Ip) { " · S2 $($o.s2Ip):$($o.ingestPort)" } else { ' (1S)' }) } else { "S http://$($o.sIp):$($o.lbPort)" }
    $msg = "{0}대 · {1} · 장비/agent {3} 로 발생기를 띄웁니다(발사는 아직).`n{4} · O http://{2}:9090`n시작할까요?" -f $o.vehicles, $o.mode, $o.oIp, $o.devicesPerAgent, $lbText
    if ([System.Windows.Forms.MessageBox]::Show($msg, '발생기 켜기', 'YesNo', 'Question') -eq 'Yes') { Open-Ps $GUpScript @('-Yes') }
}
$btnStart = New-Btn '③ 실험 시작(발사)' 140 {
    $o = Save-FromForm
    $cur = Load-State
    if (-not $cur) { [System.Windows.Forms.MessageBox]::Show("띄워 둔 발생기가 없습니다. 먼저 '② 발생기 켜기'.") | Out-Null; return }
    $diff = @(Get-SettingsDiff $cur $o)
    if ([bool]$cur.continuous -ne [bool]$o.continuous) { $diff += "연속 발생: $([bool]$cur.continuous) → $([bool]$o.continuous)" }
    if ($diff.Count -gt 0) {
        $warn = "띄워 둔 발생기($($cur.namespace))가 설정 창과 다릅니다. 값은 '발생기 켜기' 때 고정돼요.`n`n" + ($diff -join "`n") + "`n`n예: 설정 창 값으로 발생기를 다시 켜기(발사는 그 뒤에)`n아니요: 떠 있는 값 그대로 발사`n취소: 아무것도 안 함"
        $ans = [System.Windows.Forms.MessageBox]::Show($warn, '설정이 다릅니다', 'YesNoCancel', 'Warning')
        if ($ans -eq 'Yes') { Open-Ps $GUpScript @('-Yes'); return }
        if ($ans -ne 'No') { return }
    }
    $genTxt = if ($cur.continuous) { "연속('발생 정지' 까지, 최대 {0:N0}시간)" -f ($cur.durationSec / 3600) } else { '생성 {0:N1}분' -f ($cur.durationSec / 60) }
    $msg = "namespace {0} ({1}대 · {2})`n{3} · 대기 최대 {4:N1}분 → http://{5}:{6}`n지금 발사할까요? (namespace 당 1회)" -f $cur.namespace, $cur.vehicles, $cur.mode, $genTxt, ($cur.drainTimeoutSec / 60), $cur.sIp, $cur.lbPort
    if ([System.Windows.Forms.MessageBox]::Show($msg, '실험 시작', 'YesNo', 'Question') -eq 'Yes') { Open-Ps $RunScript }
}
$btnStart.Font = New-Object System.Drawing.Font('Malgun Gothic', 10, [System.Drawing.FontStyle]::Bold)
# 2026-11-12 연속 발생 끄기: runner 에 정지를 보낸다. 발사 창(ops814-run)이 stopped 로 마무리 · 전송 대기 · 보관까지 이어서 한다.
New-Btn '발생 정지' 100 {
    $cur = Load-State
    if (-not $cur) { [System.Windows.Forms.MessageBox]::Show('띄워 둔 발생기가 없습니다.') | Out-Null; return }
    if ([System.Windows.Forms.MessageBox]::Show("namespace $($cur.namespace) 의 발생을 지금 멈춥니다. 발사 창이 전송 대기 · 기록까지 마무리합니다.", '발생 정지', 'YesNo', 'Question') -ne 'Yes') { return }
    $r = Invoke-Tool @('run-stop', '--manifest', $cur.manifest)
    $msg = if ($r.Code -eq 0) { "정지 요청을 보냈습니다($($r.Json.runId))." } elseif ($r.Json -and $r.Json.error -eq 'NO_RUN_RECORD') { '아직 발사하지 않았습니다.' } elseif ($r.Json -and $r.Json.error -eq 'NO_ACTIVE_RUN') { '발생이 이미 끝났습니다.' } else { "정지 실패 — $(ToolMsg $r)" }
    [System.Windows.Forms.MessageBox]::Show($msg) | Out-Null
} | Out-Null
New-Btn '발생기 내리기' 110 {
    $cur = Load-State
    if (-not $cur) { [System.Windows.Forms.MessageBox]::Show('띄워 둔 발생기가 없습니다.') | Out-Null; return }
    if ([System.Windows.Forms.MessageBox]::Show("namespace $($cur.namespace) 컨테이너를 정지합니다(volume 유지).", '발생기 내리기', 'YesNo', 'Question') -eq 'Yes') { Open-Ps $GUpScript @('-Down') }
} | Out-Null
New-Btn '연결 확인' 100 {
    Save-FromForm | Out-Null
    # 배치 C′ 면 LB 가 이 PC 라 검사 대상은 이 PC IP:LB 포트(LB 가 떠 있어야 한다). 아니면 S 의 LB.
    $t = $txtIp.Text.Trim(); if ($chkLbG.Checked) { $l = Get-LanIp; if ($l) { $t = $l.IPAddress } }
    Open-Ps $CheckScript @('-SIp', $t, '-LbPort', "$([int]$numPort.Value)")
} | Out-Null
New-Btn '설정 저장' 100 { Save-FromForm | Out-Null; [System.Windows.Forms.MessageBox]::Show("저장했습니다.`n$($script:SettingsPath)") | Out-Null; Update-Est } | Out-Null
New-Btn '실험 기록' 100 { if (Test-Path $script:CsvPath) { Start-Process $script:CsvPath } else { [System.Windows.Forms.MessageBox]::Show('아직 기록이 없습니다.') | Out-Null } } | Out-Null
New-Btn '결과 폴더' 100 { New-Item -ItemType Directory -Force $script:QaRoot | Out-Null; Start-Process explorer.exe $script:QaRoot } | Out-Null
New-Btn '지표 저장' 100 { Show-ArchiveDialog } | Out-Null
New-Btn '관측 화면' 100 { Start-Process "http://$($txtOIp.Text.Trim()):3000/d/oht-overview" } | Out-Null
$grid.Controls.Add($buttons); $grid.SetColumnSpan($buttons, 2)
# 2026-11-12 6대 표준 배치 원클릭(6대 가이드): 이 창을 그 PC 에서 열고 자기 역할 버튼만 누른다. 각 런처가 서버와 관측 에이전트를 같이 띄운다
# (S = 서버 지표 host dist-app(-2) + Kafka 지표 dist-q(-2) · D = dist-d · LB = lb-1). O 관측기 IP 는 위 칸 값을 넘긴다.
$SUpScript = Join-Path $PSScriptRoot 'ops814-s-up.ps1'; $DUpScript = Join-Path $PSScriptRoot 'ops814-d-up.ps1'; $LbUpScript = Join-Path $PSScriptRoot 'ops814-lb-up.ps1'
$lblRole = New-Object System.Windows.Forms.Label; $lblRole.AutoSize = $true; $lblRole.ForeColor = [System.Drawing.Color]::DimGray
$lblRole.Margin = New-Object System.Windows.Forms.Padding(0, 12, 0, 2)
$lblRole.Text = "서버 PC 원클릭 (6대 표준: S1 · S2 = ingest · Kafka 샤드 · store · api / D = ClickHouse 만 / LB = LB + 화면) — 그 PC 에서 이 창을 열고 누른다. 관측 에이전트까지 같이 뜬다."
$grid.Controls.Add($lblRole); $grid.SetColumnSpan($lblRole, 2)
$roles = New-Object System.Windows.Forms.FlowLayoutPanel; $roles.AutoSize = $true; $roles.WrapContents = $true; $roles.Width = 560
function New-RoleBtn([string]$text, [int]$w, $onClick) {
    $b = New-Object System.Windows.Forms.Button; $b.Text = $text; $b.Width = $w; $b.Height = 30; $b.Add_Click($onClick); $roles.Controls.Add($b); return $b
}
function Confirm-Role([string]$what) { return ([System.Windows.Forms.MessageBox]::Show("$what`n관측기 O = $($txtOIp.Text.Trim()):9090 로 지표를 보냅니다. 진행할까요?", $what, 'YesNo', 'Question') -eq 'Yes') }
$script:RoleOIp = { if (Valid-Ip $txtOIp.Text.Trim()) { @('-OIp', $txtOIp.Text.Trim()) } else { @() } }
New-RoleBtn 'S1 켜기' 90 { Save-FromForm | Out-Null; if (Confirm-Role 'S1 켜기 — ingest · Kafka 샤드 · store · api + 관측(dist-app · dist-q)') { Open-Ps $SUpScript (@('-Shard', '-Api') + (& $script:RoleOIp)) } } | Out-Null
New-RoleBtn 'S2 켜기' 90 { Save-FromForm | Out-Null; if (Confirm-Role 'S2 켜기 — ingest · Kafka 샤드 · store · api + 관측(dist-app-2 · dist-q-2)') { Open-Ps $SUpScript (@('-Shard', '-Api', '-ObsLabel', 'dist-app-2') + (& $script:RoleOIp)) } } | Out-Null
New-RoleBtn 'D 켜기' 90 { Save-FromForm | Out-Null; if (Confirm-Role 'D 켜기 — ClickHouse 만 + 관측(dist-d)') { Open-Ps $DUpScript (& $script:RoleOIp) } } | Out-Null
New-RoleBtn 'LB 켜기' 90 {
    if (-not (Valid-Ip $txtIp.Text.Trim())) { [System.Windows.Forms.MessageBox]::Show("LB 는 위 'S 서버 IP' 칸 = S1, 'S2 IP' 칸 = S2 를 upstream 으로 쓴다. S1 IP 를 넣어 주세요.") | Out-Null; return }
    Save-FromForm | Out-Null
    if (Confirm-Role "LB 켜기 — LB(→ S1 $($txtIp.Text.Trim())$(if ($txtS2Ip.Text.Trim()) { " · S2 $($txtS2Ip.Text.Trim())" })) + 화면 18700 + 관측(lb-1)") { Open-Ps $LbUpScript (& $script:RoleOIp) }
} | Out-Null
New-RoleBtn 'S1 내리기' 90 { Open-Ps $SUpScript @('-Shard', '-Api', '-Down') } | Out-Null
New-RoleBtn 'S2 내리기' 90 { Open-Ps $SUpScript @('-Shard', '-Api', '-ObsLabel', 'dist-app-2', '-Down') } | Out-Null
New-RoleBtn 'D 내리기' 90 { Open-Ps $DUpScript @('-Down') } | Out-Null
New-RoleBtn 'LB 내리기' 90 { Open-Ps $LbUpScript @('-Down') } | Out-Null
$grid.Controls.Add($roles); $grid.SetColumnSpan($roles, 2)

Update-Est
$form.AcceptButton = $btnStart
$form.Add_Activated({ Update-Est })
if ($SelfTest) {
    Write-Output "controls=$($grid.Controls.Count) buttons=$($buttons.Controls.Count) est=$($lblEst.Text) cur=$($lblCur.Text)"
    $dlg = New-ArchiveDialog
    Write-Output "archive dialog: $($script:Arc.Choices.Count) choices · $($script:Arc.Combo.Text) · $($script:Arc.Start.Text) ~ $($script:Arc.End.Text)"
    & $script:ArcSave
    $script:Arc.Combo.SelectedIndex = $script:Arc.Choices.Count - 1; Write-Output "manual: $($script:Arc.Start.Text) ~ $($script:Arc.End.Text)"; & $script:ArcSave
    $dlg.Dispose()
    $form.Dispose(); return
}
[void]$form.ShowDialog()
