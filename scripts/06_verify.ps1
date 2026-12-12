. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = "Continue"
Set-Location $Root

Start-Log "06_verify"
Note "Этап 5. Финальная проверка: топики целиком, таблица stream.vacancy_answers в каталоге ДЗ 6 — потери, повторы, колонки; выгрузка results/answers.csv"
Step { kafka kafka-consumer-groups.sh --describe --group hw7-decision --group hw7-sink }
Step { foreach ($t in "vacancies", "answers") { kafka kafka-get-offsets.sh --topic $t } }
Step { uvpy -m hhstream.verify }
Step { uvpy -m hhstream.inspect_catalog }
Finish
