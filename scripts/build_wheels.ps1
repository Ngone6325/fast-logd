<#
.SYNOPSIS
Build release Windows wheels (bundling `fast-logd.exe` inside each wheel) for uv / pip distribution.
#>
param(
    [string[]]$PythonVersions = @("3.10", "3.11", "3.12", "3.13", "3.14", "3.14t", "3.15", "3.15t"),
    [string]$OutDir = "dist"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

Write-Host "=== 1. Building release fast-logd daemon ==="
cargo build --release -p fast-logd --bin fast-logd
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "=== 2. Staging fast-logd.exe into wheel_data/scripts/ & cleaning __pycache__ ==="
Get-ChildItem -Path (Join-Path $Root "python\fast_logd") -Recurse -Force -Include "__pycache__", "*.pyc", "*.pyd", "*.pdb" -ErrorAction SilentlyContinue | Remove-Item -Recurse -Force -ErrorAction SilentlyContinue
$scriptsDir = Join-Path $Root "wheel_data\scripts"
New-Item -ItemType Directory -Path $scriptsDir -Force | Out-Null
Copy-Item -Path (Join-Path $Root "target\release\fast-logd.exe") -Destination (Join-Path $scriptsDir "fast-logd.exe") -Force

Write-Host "=== 3. Resolving Python interpreters via uv ==="
$interpreters = @()
foreach ($ver in $PythonVersions) {
    $pyPath = & uv python find $ver 2>$null
    if ($LASTEXITCODE -eq 0 -and $pyPath) {
        Write-Host "  Found Python $ver -> $pyPath"
        $interpreters += $pyPath.Trim()
    } else {
        Write-Warning "  Python $ver not found via uv (run 'uv python install $ver' to include it)"
    }
}
if ($interpreters.Count -eq 0) {
    throw "No Python interpreters found!"
}

$outPath = Join-Path $Root $OutDir
if (Test-Path $outPath) {
    Get-ChildItem $outPath -Filter "fast_logd-*.whl" | Remove-Item -Force
} else {
    New-Item -ItemType Directory -Path $outPath -Force | Out-Null
}

Write-Host "=== 4. Building release wheels via maturin ==="
$maturinExe = Join-Path $Root ".venv\Scripts\maturin.exe"
if (-not (Test-Path $maturinExe)) {
    $maturinExe = "maturin"
}
$maturinArgs = @("build", "--release", "--out", $outPath)
foreach ($interp in $interpreters) {
    $maturinArgs += @("-i", $interp)
}
& $maturinExe @maturinArgs
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host ""
Write-Host "=== Built wheels in $outPath ==="
Get-ChildItem $outPath -Filter "*.whl" | Select-Object Name, @{Name="SizeMB";Expression={[math]::Round($_.Length/1MB, 2)}} | Format-Table -AutoSize
