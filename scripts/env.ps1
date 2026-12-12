$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUTF8 = "1"
if (-not $env:HW7_WAREHOUSE) { $env:HW7_WAREHOUSE = "C:\itmo\vk\task6\warehouse" }
if (-not $env:HW7_MODEL) { $env:HW7_MODEL = "d3:2b" }
$script:Ollama = if ($env:HW7_OLLAMA_EXE) { $env:HW7_OLLAMA_EXE } else { Join-Path $env:LOCALAPPDATA "Programs\Ollama\ollama.exe" }
$script:Root = Split-Path $PSScriptRoot -Parent
$script:LogDir = Join-Path $script:Root "logs"
$script:Kafka = "hw7-kafka"
$script:KafkaBin = "/opt/kafka/bin"
New-Item -ItemType Directory -Force $script:LogDir | Out-Null
[Console]::OutputEncoding = [Text.Encoding]::UTF8

$script:Failed = $false

function uvpy {
    & uv run --project $script:Root --quiet python @args 2>&1 | ForEach-Object { "$_" } |
        Where-Object { $_ -ne "System.Management.Automation.RemoteException" }
    if ($LASTEXITCODE -ne 0) { "[exit code $LASTEXITCODE]"; $script:Failed = $true }
}

function kafka([string]$Tool) {
    & docker exec $script:Kafka "$script:KafkaBin/$Tool" --bootstrap-server kafka:19092 @args 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { "[exit code $LASTEXITCODE]"; $script:Failed = $true }
}

function Start-Log([string]$Name) {
    $script:CurrentLog = Join-Path $script:LogDir "$Name.txt"
    Set-Content -Path $script:CurrentLog -Value "" -Encoding utf8
}

function Write-Log([string]$Text) {
    for ($i = 1; $i -le 20; $i++) {
        try {
            Add-Content -Path $script:CurrentLog -Value $Text -Encoding utf8 -ErrorAction Stop
            return
        } catch [System.IO.IOException] {
            Start-Sleep -Milliseconds (100 * $i)
        }
    }
    throw "cannot write $script:CurrentLog"
}

function Step([scriptblock]$Block) {
    $header = "PS> " + $Block.ToString().Trim()
    $t0 = Get-Date
    $body = ((& $Block 2>&1) | ForEach-Object { if ($_ -is [System.Management.Automation.ErrorRecord]) { "$_" } else { $_ } } |
        Out-String -Width 1000).TrimEnd()
    $elapsed = ((Get-Date) - $t0).TotalSeconds.ToString("N1")
    $text = "$header`n$body`n# $elapsed s`n"
    Write-Log $text
    Write-Host $text
}

function Note([string]$Text) {
    Write-Log "# $Text`n"
    Write-Host "# $Text`n"
}

function Finish {
    if ($script:Failed) {
        Write-Host "some steps failed, see $script:CurrentLog"
        exit 1
    }
}
