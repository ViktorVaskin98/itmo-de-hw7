param([string[]]$Stages = @("01_batch", "02_kafka", "03_models", "04_longtest", "05_stream", "06_verify"))
$ErrorActionPreference = "Stop"
$Stages = @($Stages | ForEach-Object { $_ -split "," } | Where-Object { $_ })
$root = Split-Path $PSScriptRoot -Parent
Set-Location $root

function Run([string]$Script) {
    Write-Host "=== $Script"
    $t0 = Get-Date
    & powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "$PSScriptRoot\$Script"
    $code = $LASTEXITCODE
    Add-Content logs\run_all.txt ("{0}  {1,-14} {2,6:N0} s  exit {3}" -f $t0.ToString("yyyy-MM-dd HH:mm:ss"), $Script, ((Get-Date) - $t0).TotalSeconds, $code) -Encoding utf8
    if ($code -ne 0) { throw "$Script failed" }
}

New-Item -ItemType Directory -Force logs | Out-Null
if ($Stages.Count -eq 6) { Remove-Item logs\run_all.txt -ErrorAction SilentlyContinue }
foreach ($s in $Stages) {
    Run "$s.ps1"
}
