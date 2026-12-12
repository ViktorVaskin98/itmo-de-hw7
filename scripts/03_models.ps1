. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = "Continue"
Set-Location $Root

Start-Log "03_models"
Note "Выбор модели. Три decision-модели из библиотеки Ollama на CPU, 30 вакансий silver сразу после батча потока (в поток они не попадают). Ориентир для сравнения: грейд по названию и опыту из hh, формат по ключевым словам и графику hh"
Step { & $Ollama --version }
Step { & $Ollama list }
Step { Get-CimInstance Win32_Processor | ForEach-Object { "$($_.Name), $($_.NumberOfLogicalProcessors) logical cores" }; "RAM {0:N1} GB" -f ((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB) }
Step { uvpy -m hhstream.models --models laya:322m-multilingual-bf16 kev:0.8b-q8_0 d3:2b --size 30 }
Finish
