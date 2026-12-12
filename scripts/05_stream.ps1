. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = "Continue"
Set-Location $Root

$py = Join-Path $Root ".venv\Scripts\python.exe"
$work = Join-Path $Root "work"
New-Item -ItemType Directory -Force $work | Out-Null
$chunk = if ($env:HW7_CHUNK_CHARS) { $env:HW7_CHUNK_CHARS } else { "1500" }
$stopAt = if ($env:HW7_STOP_AT) { [int]$env:HW7_STOP_AT } else { 75 }
$pauseSec = if ($env:HW7_PAUSE) { [int]$env:HW7_PAUSE } else { 120 }
$limit = if ($env:HW7_LIMIT) { [int]$env:HW7_LIMIT } else { 150 }
$events = "logs\decision_events.jsonl"

function Start-Svc([string]$Name, [string[]]$Arguments) {
    $p = Start-Process -FilePath $py -ArgumentList $Arguments -WorkingDirectory $Root -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput "$work\$Name.out" -RedirectStandardError "$work\$Name.err"
    $null = $p.Handle
    "started $Name, pid $($p.Id)"
    $p
}

function Count-Answers {
    if (-not (Test-Path $events)) { return 0 }
    @(Get-Content $events -Encoding UTF8 | Where-Object { $_ -match '"kind": "answer"' }).Count
}

function Describe-Groups {
    kafka kafka-consumer-groups.sh --describe --group hw7-decision --group hw7-sink
}

Start-Log "05_stream"
Note "Этап 4. Поток: приёмник и сервис модели запускаются в фоне, отправитель шлёт 150 вакансий; лаг групп снимает kafka-consumer-groups.sh раз в 15 с (logs/lag.tsv); после $stopAt ответов сервис модели убивается Stop-Process -Force, через $pauseSec с запускается снова"
foreach ($f in "decision_service.txt", "decision_events.jsonl", "sink.txt", "producer.txt", "lag.tsv", "lag_raw.txt") {
    Remove-Item (Join-Path $LogDir $f) -ErrorAction SilentlyContinue
}
Step { "model $env:HW7_MODEL, chunk_chars $chunk"; & $Ollama ps }
Step { "groups: " + ((kafka kafka-consumer-groups.sh --list) -join ", ") }

$script:sink = $null; $script:lag = $null; $script:dec = $null
Step {
    $script:sink = Start-Svc "sink" @("-m", "hhstream.sink", "--recreate", "--expect", "$limit", "--log", "logs\sink.txt", "--pid", "work\sink.pid")
    $script:sink[0]
    $script:lag = Start-Svc "lagwatch" @("-m", "hhstream.lagwatch", "--every", "15", "--out", "logs\lag.tsv", "--raw", "logs\lag_raw.txt", "--pid", "work\lagwatch.pid")
    $script:lag[0]
    $script:dec = Start-Svc "decision1" @("-m", "hhstream.service", "--chunk-chars", $chunk, "--log", "logs\decision_service.txt", "--events", $events, "--pid", "work\decision.pid")
    $script:dec[0]
}
$sinkProc = $script:sink[-1]; $lagProc = $script:lag[-1]; $decProc = $script:dec[-1]
Start-Sleep 20
Step { uvpy -m hhstream.producer --limit $limit --log logs\producer.txt }

while ((Count-Answers) -lt $stopAt) {
    if ($decProc.HasExited) { Note "decision service exited early with code $($decProc.ExitCode)"; $script:Failed = $true; break }
    Start-Sleep 2
}
Step {
    $victim = [int](Get-Content work\decision.pid)
    $n = Count-Answers
    $t = Get-Date -Format "HH:mm:ss.fff"
    Stop-Process -Id $victim -Force
    "$t answers so far: $n; Stop-Process -Force pid $victim (python.exe of the service, its venv launcher is pid $($decProc.Id))"
    Start-Sleep 2
    "service process alive: $([bool](Get-Process -Id $victim -ErrorAction SilentlyContinue)), launcher exited: $($decProc.HasExited)"
    "last lines of the service log:"
    Get-Content logs\decision_service.txt -Encoding UTF8 -Tail 3
}
Step { Describe-Groups }
Note "Сервис модели остановлен, ждём $pauseSec с. Отправитель и приёмник продолжают работать"
Start-Sleep $pauseSec
Step { Describe-Groups }
Step {
    $script:dec2 = Start-Svc "decision2" @("-m", "hhstream.service", "--chunk-chars", $chunk, "--idle-exit", "120", "--log", "logs\decision_service.txt", "--events", $events, "--pid", "work\decision.pid")
    $script:dec2[0]
}
$dec2Proc = $script:dec2[-1]
Start-Sleep 45
Step { Get-Content logs\decision_service.txt -Encoding UTF8 | Select-String "assigned|ready|processed in this run" | ForEach-Object { $_.Line } }

$sinkProc.WaitForExit(4 * 3600 * 1000) | Out-Null
$dec2Proc.WaitForExit(600 * 1000) | Out-Null
Start-Sleep 20
Stop-Process -Id ([int](Get-Content work\lagwatch.pid)) -Force -ErrorAction SilentlyContinue
Step { "sink exit code $($sinkProc.ExitCode), decision (2nd run) exit code $($dec2Proc.ExitCode)"; Get-Content logs\sink.txt -Encoding UTF8 -Tail 4 }
Step { Describe-Groups }
Step { Get-Content logs\decision_service.txt -Encoding UTF8 | Select-String "assigned|ready|processed in this run|exiting|offset +7[0-9] |offset +8[0-2] " | ForEach-Object { $_.Line } }
Step { uvpy -m hhstream.metrics }
Step {
    foreach ($n in "sink", "lagwatch", "decision1", "decision2") {
        $lines = @(Get-Content "$work\$n.err" -Encoding UTF8 -ErrorAction SilentlyContinue)
        "stderr of ${n}: $($lines.Count) lines"
        $lines | Select-Object -First 3
    }
}
Finish
