. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = "Continue"
Set-Location $Root

Start-Log "01_batch"
Note "Этап 1. Батч для отправителя: silver.vacancies из каталога ДЗ 6, сортировка по дате публикации и vacancy_id по убыванию, повторы description убираются (остаётся первая), первые 150"
Step { uvpy -m hhstream.batch --size 150 }
Finish
