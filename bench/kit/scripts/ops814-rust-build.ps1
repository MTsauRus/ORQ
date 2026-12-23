# QA-916 · Rust 수신 · 저장 워커 이미지(SRV-214) 만들기 — 서버(S) PC 에서 한 번. 더블클릭: bench\kit\Rust 이미지 만들기.cmd
#   bench\kit\scripts\ops814-rust-build.ps1            oht-ingest-rs:local · oht-store-rs:local 빌드(인터넷 필요: rust 베이스 · crate)
#   bench\kit\scripts\ops814-rust-build.ps1 -Save      빌드 뒤 bench\kit\docker-images\oht-rust-images.tar 로 저장(인터넷 없는 PC 에 옮겨 이미지 넣기.cmd)
#   bench\kit\scripts\ops814-rust-build.ps1 -Status    이미지 유무 · 만든 시각만
# 빌드 정의는 infra/rust/Dockerfile(rust/README.md). 첫 빌드는 crate 내려받기 · 컴파일로 10분 넘게 걸릴 수 있다. 두 번째부터는 캐시로 빠르다.
# 서버 켜기 (Rust).cmd 는 이 두 이미지가 없으면 멈춘다(overlay 가 pull_policy never).
[CmdletBinding()]
param([switch]$Save, [switch]$Status, [string]$Tag = 'local')
. "$PSScriptRoot\ops814-common.ps1"
Set-Location $script:RepoRoot
$ErrorActionPreference = 'Continue'
if (-not $Status) { Enter-SingleInstance 'rust-build' }

$images = @(
    [pscustomobject]@{ Bin = 'oht-ingest'; Image = "oht-ingest-rs:$Tag" },
    [pscustomobject]@{ Bin = 'oht-store';  Image = "oht-store-rs:$Tag" }
)
$tarDir = Join-Path $script:RepoRoot 'bench\kit\docker-images'
$tarPath = Join-Path $tarDir 'oht-rust-images.tar'

Step "Rust 이미지 $(if ($Status) { '상태' } else { '만들기' })"
if (-not (Start-DockerDesktop 4)) { Abort "Docker 가 뜨지 않음. Docker Desktop 오류창이 있으면 Quit 을 누르고(Reset 금지) 다시 실행." }
Ok "Docker $(docker version --format '{{.Server.Version}}')"
if (-not (Test-Path (Join-Path $script:RepoRoot 'infra\rust\Dockerfile'))) { Abort "infra\rust\Dockerfile 없음 — 저장소가 SRV-214 가 들어간 dev 커밋인지 확인(git log --oneline -1)" }

function Show-Images {
    foreach ($i in $images) {
        $info = docker image inspect $i.Image --format '{{.Id}} {{.Created}}' 2>$null
        if ($LASTEXITCODE -eq 0) { Ok "$($i.Image)  $info" } else { Warn "$($i.Image) 없음" }
    }
}
if ($Status) { Show-Images; exit 0 }

$log = Join-Path $script:LogDir "rust-build-$(Get-Date -Format 'yyyyMMdd-HHmmss').log"
New-Item -ItemType Directory -Force $script:LogDir | Out-Null
foreach ($i in $images) {
    Step "docker build $($i.Image) (BIN=$($i.Bin))"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    # BuildKit 캐시 마운트(Dockerfile 의 --mount=type=cache)를 쓰려면 DOCKER_BUILDKIT=1. Docker Desktop 은 기본이다.
    $env:DOCKER_BUILDKIT = '1'
    docker build -f infra/rust/Dockerfile --build-arg "BIN=$($i.Bin)" -t $i.Image rust 2>&1 | Tee-Object -FilePath $log -Append | ForEach-Object { "$_" } | Select-Object -Last 15
    if ($LASTEXITCODE -ne 0) { Abort "$($i.Image) 빌드 실패 — 전체 출력 $log. 인터넷(rust:1.90-bookworm · crates.io) 이 되는지, 디스크 여유가 있는지 확인" }
    Ok "$($i.Image) 완료 ($([int]$sw.Elapsed.TotalSeconds)초)"
}
Show-Images

if ($Save) {
    Step "tar 저장"
    New-Item -ItemType Directory -Force $tarDir | Out-Null
    docker save -o $tarPath @($images | ForEach-Object { $_.Image })
    if ($LASTEXITCODE -ne 0) { Abort "docker save 실패" }
    Ok "$tarPath ($([math]::Round((Get-Item $tarPath).Length / 1MB)) MB) — 인터넷 없는 S 에 bench\kit\docker-images\ 로 복사한 뒤 이미지 넣기.cmd"
}

Write-Host ""
Write-Host "  다음          bench\kit\서버 켜기 (Rust).cmd   (같은 infra\dist\s.env 로 Rust 수신 · 저장 워커를 띄운다)" -ForegroundColor Cyan
Write-Host "  Java 로 복귀  bench\kit\서버 켜기 (Rust).cmd -Down  →  bench\kit\서버 켜기.cmd" -ForegroundColor Cyan
Exit-Launcher 0
