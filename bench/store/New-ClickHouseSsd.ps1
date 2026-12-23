[CmdletBinding()]
param(
    [string]$VhdPath = 'D:\OHT_BENCH\ClickHouse\clickhouse-data.vhdx',
    [string]$StatePath = (Join-Path $PSScriptRoot '..\results\STO-403\ssd-volume-state.json'),
    [switch]$Complete,
    [switch]$ResumeBlank
)

# Only creates the newly approved data disk. Never formats PHYSICALDRIVE1, D:,
# another VHD, or a disk that already has a filesystem. Existing data is not moved.
$ErrorActionPreference = 'Stop'
$state = [ordered]@{ phase = 'checking'; path = $VhdPath; max_bytes = 1TB; created_at = (Get-Date).ToString('o') }
function Save-State {
    $state | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $StatePath -Encoding UTF8
}
function Invoke-Linux([string[]]$Arguments) {
    # Windows PowerShell otherwise treats mke2fs's informational stderr as terminating.
    $previousPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $result = & wsl.exe -d Ubuntu -u root -- @Arguments 2>&1
        $commandExit = $LASTEXITCODE
    } finally { $ErrorActionPreference = $previousPreference }
    if ($commandExit -ne 0) { throw "WSL command failed ($commandExit): $($Arguments[0])" }
    return ($result -join "`n")
}
function Read-Disks {
    $json = Invoke-Linux @('lsblk', '--json', '--bytes', '--output', 'NAME,PATH,SIZE,TYPE,FSTYPE,MOUNTPOINTS,UUID,SERIAL,WWN')
    return @((ConvertFrom-Json $json).blockdevices)
}
function Fingerprint($Disks) {
    # Docker CLI ISO loop mounts may appear/disappear between WSL sessions.
    # Only block disks can be format candidates; every pre-existing disk must stay unchanged.
    return ($Disks | Where-Object { $_.type -eq 'disk' } | Sort-Object path | Select-Object path,size,type,fstype,uuid,serial,wwn | ConvertTo-Json -Compress)
}

try {
    $administrator = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
    if (-not $administrator.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
        throw 'Run this one-time setup as Administrator.'
    }
    $resolved = [IO.Path]::GetFullPath($VhdPath)
    if ($resolved -cne 'D:\OHT_BENCH\ClickHouse\clickhouse-data.vhdx') { throw 'Unexpected target path.' }
    foreach ($ancestor in @('D:\', 'D:\OHT_BENCH', 'D:\OHT_BENCH\ClickHouse', $resolved)) {
        if ((Test-Path -LiteralPath $ancestor) -and
            ((Get-Item -LiteralPath $ancestor -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw 'Reparse points are not allowed in the approved SSD path.'
        }
    }
    $volume = Get-Volume -DriveLetter D
    $disk = Get-Partition -DriveLetter D | Get-Disk
    if ($disk.FriendlyName -ne 'Samsung PSSD T7' -or $disk.BusType -ne 'USB' -or
        $volume.FileSystem -ne 'NTFS' -or $disk.Size -lt 1900000000000 -or
        $volume.SizeRemaining -lt (1TB + 200GB)) { throw 'Approved SSD identity or free-space check failed.' }
    $parent = Split-Path -Parent $resolved
    New-Item -ItemType Directory -Path $parent -Force | Out-Null
    New-Item -ItemType Directory -Path (Split-Path -Parent $StatePath) -Force | Out-Null
    if ($Complete) {
        $saved = Get-Content -LiteralPath $StatePath -Raw -Encoding UTF8 | ConvertFrom-Json
        $expectedPhase = $saved.phase -eq 'attached_checked' -or
            ($ResumeBlank -and $saved.phase -eq 'formatting_new_vhd_only')
        if (-not $expectedPhase -or $saved.path -ne $resolved -or $saved.ssd_unique_id -ne $disk.UniqueId) {
            throw 'Only the inspected new attachment may be completed.'
        }
        $vhd = Get-VHD -Path $resolved
        if ([string]$vhd.DiskIdentifier -ne $saved.vhd_identifier -or $vhd.Size -ne 1TB) { throw 'VHD identity changed.' }
        foreach ($property in $saved.PSObject.Properties) { $state[$property.Name] = $property.Value }
        $before = @($saved.before_devices)
        # Verify causality: detaching this exact VHD must restore the original device set.
        & wsl.exe --unmount $resolved
        if ($LASTEXITCODE -ne 0) { throw 'Owned VHD detach failed.' }
        if ((Fingerprint (Read-Disks)) -cne (Fingerprint $before)) { throw 'Unexpected block-device change; no format.' }
        & wsl.exe --mount --vhd $resolved --bare
        if ($LASTEXITCODE -ne 0) { throw 'Owned VHD reattach failed.' }
    } else {
        if (Test-Path -LiteralPath $resolved) { throw 'VHD already exists; do not overwrite or reformat.' }
        if (Test-Path -LiteralPath $StatePath) { throw 'Setup state exists; inspect before resuming.' }
        $before = Read-Disks
        $state.before_devices = $before
        $state.ssd_number = $disk.Number
        $state.ssd_unique_id = $disk.UniqueId
        $state.phase = 'creating'; Save-State
        $vhd = New-VHD -Path $resolved -Dynamic -SizeBytes 1TB
        $state.vhd_identifier = [string]$vhd.DiskIdentifier
        $state.phase = 'created'; Save-State
        & wsl.exe --mount --vhd $resolved --bare
        if ($LASTEXITCODE -ne 0) { throw 'Attaching new VHD failed; leave it intact for inspection.' }
        $state.phase = 'attached'; Save-State
    }
    $after = Read-Disks
    # WSL attachment can return before udev exposes the serial/WWN.
    # Wait only for identity metadata; never relax the exact identity checks.
    for ($attempt = 0; $Complete -and $attempt -lt 20; $attempt++) {
        $pending = @($after | Where-Object { $_.type -eq 'disk' -and $_.path -notin @($before.path) })
        if ($pending.Count -eq 1 -and $pending[0].serial -and $pending[0].wwn) { break }
        Start-Sleep -Milliseconds 250
        $after = Read-Disks
    }
    $added = @($after | Where-Object { $_.type -eq 'disk' -and $_.path -notin @($before.path) })
    if ((Fingerprint @($after | Where-Object { $_.path -in @($before.path) })) -cne (Fingerprint $before)) {
        throw 'An existing device changed; no formatting performed.'
    }
    if ($added.Count -ne 1) { throw 'New Linux device is ambiguous; no formatting performed.' }
    $target = $added[0]
    $state.last_observed_device = $target
    if ($Complete -and (-not $target.serial -or $target.serial -ne $saved.linux_identity.serial -or
        $target.wwn -ne $saved.linux_identity.wwn)) { throw 'VHD serial/WWN changed across detach/reattach.' }
    if ($target.type -ne 'disk' -or [long]$target.size -ne 1TB -or $target.fstype -or
        $target.uuid -or @($target.children | Where-Object { $_ }).Count -gt 0 -or
        @($target.mountpoints | Where-Object { $_ }).Count -gt 0 -or
        $target.path -notmatch '^/dev/sd[a-z]+$') { throw 'New blank device verification failed.' }
    $state.linux_device = $target.path
    $state.linux_identity = $target
    if (-not $Complete) {
        $state.phase = 'attached_checked'; Save-State
        Write-Output 'New VHD attached, not formatted. Inspect identity, then explicitly use -Complete.'
        return
    }
    $signatures = ConvertFrom-Json (Invoke-Linux @('wipefs', '--no-act', '--json', $target.path))
    if (@($signatures.signatures | Where-Object { $_ }).Count -gt 0) {
        throw 'Existing filesystem signature found; do not reformat.'
    }
    $state.phase = 'formatting_new_vhd_only'; Save-State
    Invoke-Linux @('mkfs.ext4', '-m', '0', '-L', 'OHT_CH_SSD', $target.path) | Out-Null
    $state.filesystem_uuid = (Invoke-Linux @('blkid', '-s', 'UUID', '-o', 'value', $target.path)).Trim()
    if (-not $state.filesystem_uuid) { throw 'No filesystem UUID after formatting.' }
    $state.phase = 'formatted'; Save-State
    & wsl.exe --unmount $resolved
    if ($LASTEXITCODE -ne 0) { throw 'Detach of the new VHD failed.' }
    & wsl.exe --mount --vhd $resolved --name oht-ch-ssd
    if ($LASTEXITCODE -ne 0) { throw 'Mount of the new ext4 VHD failed.' }
    $mount = ConvertFrom-Json (Invoke-Linux @('findmnt', '--json', '--output', 'SOURCE,FSTYPE,TARGET,UUID', '/mnt/wsl/oht-ch-ssd'))
    if ($mount.filesystems.Count -ne 1 -or $mount.filesystems[0].fstype -ne 'ext4' -or
        $mount.filesystems[0].uuid -ne $state.filesystem_uuid) { throw 'Mounted filesystem identity mismatch.' }
    $state.mount = '/mnt/wsl/oht-ch-ssd'
    if ($state.Contains('error')) { $state.previous_setup_error = $state.error; $state.Remove('error') }
    $state.phase = 'mounted'; Save-State
    Write-Output 'Created and mounted the approved new ext4 VHD. Existing databases were not moved.'
} catch {
    # Preserve any created VHD and partial state. Never retry formatting automatically.
    if ($state.phase -ne 'checking') {
        $state.error = $_.Exception.Message
        $state.failed_at = (Get-Date).ToString('o')
        Save-State
    }
    throw
}
