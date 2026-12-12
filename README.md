# ДЗ 7. Потоковая разметка вакансий: Kafka, decision model, Iceberg

Вариант 6 — «Программист, разработчик на C и C++». 150 вакансий из слоя silver
[ДЗ 6](https://github.com/ViktorVaskin98/itmo-de-hw6) идут через Kafka: отправитель кладёт их по одной в топик
`vacancies`, сервис модели спрашивает у decision model в Ollama грейд и формат работы и пишет ответ в топик `answers`,
приёмник дописывает ответы в таблицу Iceberg `stream.vacancy_answers` в каталоге ДЗ 6.

Отчёт: [`hw7_kafka_stream_vaskin_viktor.pdf`](hw7_kafka_stream_vaskin_viktor.pdf).
Ответы модели, выгруженные из Iceberg: [`results/answers.csv`](results/answers.csv).

## Что внутри

```
compose.yaml             Kafka 4.1.1 в одном контейнере (KRaft), порт 9092
schemas/                 JSON Schema сообщений: vacancy.schema.json (топик vacancies), answer.schema.json (answers)
src/hhstream/
  settings.py            адреса Kafka и Ollama, модель, топики, группы, путь к каталогу ДЗ 6
  messages.py            сообщения Vacancy и Answer, проверка по схеме при записи и чтении
  lake.py                каталог SQLite ДЗ 6, схема таблицы stream.vacancy_answers
  batch.py               этап 1: 150 вакансий из silver (от новых к старым, повторы описаний убраны)
  decider.py             клиент Ollama /v1/systemone, нарезка описания на части, сведение ответов частей
  reference.py           грубый ориентир для проверки: грейд по названию и опыту hh, формат по ключевым словам
  models.py              выбор модели: три модели на 30 вакансиях вне батча
  longtest.py            проверка на 20 самых длинных вакансиях: формат по целому тексту и по частям
  producer.py            сервис 1: отправитель
  service.py             сервис 2: decision model, группа hw7-decision, offset коммитится после отправки ответа
  sink.py                сервис 3: приёмник, группа hw7-sink, пачки в Iceberg, повторы по vacancy_id отбрасываются
  lagwatch.py            лаг групп через kafka-consumer-groups.sh раз в 15 с -> logs/lag.tsv
  metrics.py             скорость, лаг, проверка перезапуска по журналам
  verify.py              финальная проверка: потери, повторы, колонки; выгрузка results/answers.csv
  schemacheck.py         пример сообщений и отказ схемы на неверных полях
scripts/                 01_batch ... 06_verify и run_all; env.ps1 пишет вывод шагов в logs/
tests/                   pytest: нарезка и сведение ответов, схемы, отбор батча, ориентир
tools/                   графики и сборка фрагментов логов для отчёта
data/batch.jsonl         батч отправителя
results/                 answers.csv, пилот моделей, проверка на длинных вакансиях
logs/                    выводы этапов, журналы сервисов, события сервиса модели, замеры лага
report/                  LaTeX-исходник отчёта
```

## Как запустить

Нужны Docker Desktop, [uv](https://docs.astral.sh/uv/), [Ollama](https://ollama.com) 0.40.9+ с моделью `d3:2b`
(`ollama pull d3:2b`, для пилота ещё `kev:0.8b-q8_0` и `laya:322m-multilingual-bf16`) и каталог ДЗ 6 в
`C:\itmo\vk\task6\warehouse` (или `$env:HW7_WAREHOUSE`).

```powershell
uv sync
uv run pytest
.\scripts\run_all.ps1     # 01_batch, 02_kafka, 03_models, 04_longtest, 05_stream, 06_verify
```

`02_kafka.ps1` пересоздаёт топики и удаляет группы, `05_stream.ps1` пересоздаёт таблицу ответов.

## Результат последнего прогона

| | |
|---|---|
| модель | `d3:2b` в Ollama 0.40.21 на CPU (Ryzen 5 7640HS), выбрана по пилоту на 30 вакансиях из трёх |
| нарезка | части по 1 500 символов, правило «хоть одна часть гибрид/удалённо»; проверено на 20 самых длинных |
| скорость | 2,84 вакансии/мин, медиана 20,8 с на вакансию |
| лаг `hw7-decision` | максимум 149, убывает до 0 за ~53 мин работы сервиса |
| отказ | `Stop-Process -Force` после 75 ответов, пауза 120 с, перезапуск продолжил с offset 75 |
| Iceberg | 150 строк, 150 разных `vacancy_id`, 0 повторов, 0 потерь |

Логи всех этапов — в `logs/`, график лага — в отчёте.
