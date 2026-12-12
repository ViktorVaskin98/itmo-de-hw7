. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = "Continue"
Set-Location $Root

Start-Log "02_kafka"
Note "Этап 2. Kafka 4.1 в одном контейнере (KRaft, брокер и контроллер в одном процессе), два топика без удаления сообщений по времени и размеру, схемы сообщений JSON Schema в schemas/"
Step { docker version --format "client {{.Client.Version}}, server {{.Server.Version}}" }
Step { docker compose up -d --wait 2>&1 | ForEach-Object { "$_" } }
Step { docker ps --filter "name=hw7-kafka" --format "{{.Names}}  {{.Image}}  {{.Status}}  {{.Ports}}" }
Step { kafka kafka-broker-api-versions.sh | Select-Object -First 1 }
Note "Чистый старт: старые топики и группы удаляются, если остались от прошлого прогона"
Step {
    $groups = kafka kafka-consumer-groups.sh --list
    foreach ($g in "hw7-decision", "hw7-sink", "hw7-verify") { if ($groups -contains $g) { kafka kafka-consumer-groups.sh --delete --group $g } }
    $topics = kafka kafka-topics.sh --list
    foreach ($t in "vacancies", "answers") { if ($topics -contains $t) { kafka kafka-topics.sh --delete --topic $t } }
    Start-Sleep 3
    "topics now: " + ((kafka kafka-topics.sh --list) -join ", ")
}
Step {
    foreach ($t in "vacancies", "answers") {
        kafka kafka-topics.sh --create --topic $t --partitions 1 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=-1 --config cleanup.policy=delete
    }
}
Step { foreach ($t in "vacancies", "answers") { kafka kafka-topics.sh --describe --topic $t } }
Step { kafka kafka-configs.sh --describe --entity-type topics --entity-name vacancies }
Step { Get-Content schemas\vacancy.schema.json -Encoding UTF8 }
Step { Get-Content schemas\answer.schema.json -Encoding UTF8 }
Step { uvpy -m hhstream.schemacheck }
Finish
