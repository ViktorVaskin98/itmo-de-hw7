import argparse
import json
import time
from pathlib import Path

from confluent_kafka import KafkaError, Message, Producer

from hhstream.messages import Vacancy, key, now_iso
from hhstream.runlog import RunLog, stdout_utf8
from hhstream.settings import TOPIC_VACANCIES, Settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Сервис 1: отправитель вакансий в топик vacancies")
    parser.add_argument("--interval", type=float, default=0.0, help="пауза между вакансиями, с")
    parser.add_argument("--limit", type=int, default=0, help="отправить только первые N (пробный прогон)")
    parser.add_argument("--log", type=Path)
    args = parser.parse_args()
    stdout_utf8()
    s = Settings()
    log = RunLog(args.log)

    rows = [json.loads(line) for line in s.batch_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    if args.limit:
        rows = rows[: args.limit]
    producer = Producer(
        {
            "bootstrap.servers": s.bootstrap,
            "client.id": "hw7-producer",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 0,
            "compression.type": "zstd",
        }
    )
    delivered: list[tuple[int, int]] = []
    errors: list[str] = []

    def on_delivery(err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            errors.append(f"{msg.key()!r}: {err}")
        else:
            delivered.append((int(msg.key() or b"0"), msg.offset() or 0))

    log(f"[producer] {len(rows)} vacancies from {s.batch_file.name} -> topic {TOPIC_VACANCIES} at {s.bootstrap}")
    t0 = time.perf_counter()
    for i, row in enumerate(rows, 1):
        vacancy = Vacancy(
            vacancy_id=int(row["vacancy_id"]),
            name=row["name"],
            description=row["description"],
            sent_at=now_iso(),
            published_at=row["published_at"],
        )
        producer.produce(TOPIC_VACANCIES, key=key(vacancy.vacancy_id), value=vacancy.encode(), on_delivery=on_delivery)
        producer.flush(10)
        if i in (1, 2, 3, len(rows)) or i % 25 == 0:
            offset = delivered[-1][1] if delivered else -1
            log(f"[producer] sent {i:3}/{len(rows)}: id={vacancy.vacancy_id} sent_at={vacancy.sent_at} offset={offset}")
        if args.interval:
            time.sleep(args.interval)
    remaining = producer.flush(30)
    elapsed = time.perf_counter() - t0
    offsets = [o for _, o in delivered]
    log(
        f"[producer] delivered={len(delivered)}, errors={len(errors)}, not flushed={remaining}, "
        f"offsets {min(offsets)}..{max(offsets)}, unique ids={len({v for v, _ in delivered})}, {elapsed:.1f} s"
    )
    for e in errors:
        log(f"[producer] delivery error {e}")
    if errors or remaining or len(delivered) != len(rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
