# Non-interactive agent-bus client installer (Windows PowerShell).
# Safe for autonomous AI agents to execute without human input.
$ErrorActionPreference = "Stop"

$HubUrl = if ($env:ABUS_URL) { $env:ABUS_URL } else { "__HUB_URL__" }
$InstallDir = if ($env:ABUS_INSTALL_DIR) { $env:ABUS_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "agent-bus" }

if (-not (Get-Command node -ErrorAction SilentlyContinue)) {
    Write-Error "node (>=18) is required"
    exit 1
}

New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
$Manifest = Invoke-RestMethod -Uri "$HubUrl/client/manifest.json"
$TmpScript = Join-Path $InstallDir "abus.mjs.tmp"
Invoke-WebRequest -Uri "$HubUrl/client/abus.mjs" -OutFile $TmpScript

$ActualHash = (Get-FileHash -Algorithm SHA256 -Path $TmpScript).Hash.ToLowerInvariant()
if ($ActualHash -ne $Manifest.sha256.ToLowerInvariant()) {
    Remove-Item -Force $TmpScript -ErrorAction SilentlyContinue
    Write-Error "checksum mismatch: $ActualHash != $($Manifest.sha256)"
    exit 1
}

$TargetScript = Join-Path $InstallDir "abus.mjs"
Move-Item -Force $TmpScript $TargetScript

$ShimPath = Join-Path $InstallDir "abus.cmd"
Set-Content -Path $ShimPath -Value "@echo off`r`nnode `"%~dp0abus.mjs`" %*`r`n" -NoNewline

$Ver = & node $TargetScript --version
Write-Output "Installed abus $Ver to $TargetScript (wrapper: $ShimPath)"
Write-Output "Verify: node `"$TargetScript`" --url $HubUrl doctor"
