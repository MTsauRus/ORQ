# 관측기(O) 지표 저장 — Prometheus 표본 · 신호 · 메타를 data\obs-archive\ 에 보관한다(bench/obs/archive_experiment.py). GUI "지표 저장"이 연다.
#   bench\kit\scripts\ops814-archive.ps1 -Start 2026-11-02T10:00:00 -End 2026-11-02T10:25:00   이 PC 시각 구간
#   bench\kit\scripts\ops814-archive.ps1 -Minutes 30                  지금부터 30분 전까지
#   bench\kit\scripts\ops814-archive.ps1 -Minutes 30 -Label rt1000    폴더 이름 앞부분
#   bench\kit\scripts\ops814-archive.ps1 -Minutes 30 -OIp 192.168.0.6 다른 PC 의 관측기에서 받기
#   bench\kit\scripts\ops814-archive.ps1 -Minutes 30 -Archive <폴더>   기존 보관 폴더에 이어 받기
# O 와 같은 PC 가 아니어도 된다: O 의 9090 에 닿고(방화벽) 비밀번호 파일이 맞으면 된다. 비밀번호를 바꿨으면 -PasswordFile.
param(
    [ValidateRange(0, 43200)][int]$Minutes = 0, [string]$Start, [string]$End,
    [string]$Label, [string]$OIp, [string]$Archive, [string]$PasswordFile, [string]$Note, [switch]$OpenFolder, [switch]$Zip
)
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
$S = Load-Settings
if (-not $OIp) { $OIp = [string]$S.oIp }
if (-not $Label) { $Label = 'manual' }
if (-not $script:Py) { Abort "python 을 찾지 못함" }

Step "관측기 지표 저장"
Info "관측기  : http://$OIp`:9090"
Info "구간    : $(if ($Start) { "$Start ~ $(if ($End) { $End } else { "지금" })" } else { "최근 $Minutes 분" })"
Info "라벨    : $Label"
if (-not $Start -and $Minutes -lt 1) { Abort "-Start 또는 -Minutes 가 필요하다" }
function To-Utc([string]$t) { return ([datetime]::Parse($t)).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') }
$when = if ($Start) { @('--start', (To-Utc $Start)) + $(if ($End) { @('--end', (To-Utc $End)) } else { @() }) } else { @('--start', "now-${Minutes}m") }
$a = @('-I', 'bench/obs/archive_experiment.py', 'export') + $when + @('--label', $Label, '--prometheus', "http://$OIp`:9090", '--grafana', "http://$OIp`:3000")
if ($Archive) { $a += @('--archive', $Archive) }
if ($PasswordFile) { $a += @('--prom-password-file', $PasswordFile) }
if ($Note) { $a += @('--note', $Note) }
$out = & $script:Py @a 2>&1 | ForEach-Object { "$_"; Write-Host "  $_" }
$code = $LASTEXITCODE
$m = $out | Select-String '^archive: (.+)$' | Select-Object -First 1
if ($m -and $code -eq 0) {
    $dir = $m.Matches[0].Groups[1].Value
    Ok "보관: $dir (README.md 부터)"
    if ($Zip) {
        Compress-Archive -Path (Join-Path $dir '*') -DestinationPath "$dir.zip" -Force
        Ok ("전달용 zip: {0}.zip ({1:N1} MB)" -f $dir, ((Get-Item "$dir.zip").Length / 1MB))
    }
    if ($OpenFolder) { Start-Process explorer.exe $(if ($Zip) { Split-Path -Parent $dir } else { $dir }) }
    Exit-Launcher 0
}
if ($m) { Warn "일부 실패(exit $code) — $($m.Matches[0].Groups[1].Value)\manifest.json 의 windows[].errors. 같은 명령에 -Archive 로 다시"; Exit-Launcher 1 }
Abort "보관 실패(exit $code) — 관측기가 켜져 있는지, 이 PC 에서 $OIp`:9090 에 닿는지(방화벽), 비밀번호 파일이 맞는지 확인"
