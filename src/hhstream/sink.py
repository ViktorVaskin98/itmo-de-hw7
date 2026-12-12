import argparse
import time
from dataclasses import asdict
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from pyiceberg.table import Table

from hhstream.lake import answers_table, arrow_rows, catalog, snapshot_line
from hhstream.messages import Answer
from hhstream.runlog import RunLog, stdout_utf8, write_pid
from hhstream.settings import GROUP_SINK, TOPIC_ANSWERS, Settings


class Sink:
    def __init__(self, table: Table, log: RunLog) -> None:
        self.table = table
        self.log = log
        self.buffer: list[tuple[Message, Answer]] = []
        self.first_at = 0.0
        self.known = self.stored_ids()
        self.skipped = 0

    def stored_ids(self) -> set[int]:
        if self.table.current_snapshot() is None:
            return set()
        return set(self.table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())

    def add(self, msg: Message, answer: Answer) -> None:
        if not self.buffer:
            self.first_at = time.monotonic()
        self.buffer.append((msg, answer))

    def due(self, size: int, wait: float) -> bool:
        return bool(self.buffer) and (len(self.buffer) >= size or time.monotonic() - self.first_at >= wait)

    def flush(self, consumer: Consumer) -> int:
        if not self.buffer:
            return 0
        rows = []
        for msg, a in self.buffer:
            if a.vacancy_id in self.known:
                self.skipped += 1
                self.log(f"[sink] offset {msg.offset()} vacancy {a.vacancy_id} already in table, skipped")
                continue
            self.known.add(a.vacancy_id)
            rows.append(asdict(a))
        if rows:
            self.table.append(arrow_rows(rows))
        last = self.buffer[-1][0]
        consumer.commit(message=last, asynchronous=False)
        last_offset = last.offset() or 0
        offsets = f"{self.buffer[0][0].offset()}..{last_offset}"
        self.log(
            f"[sink] offsets {offsets}: appended {len(rows)}, table now {len(self.known)} vacancies; "
            f"{snapshot_line(self.table)}; committed {last_offset + 1}"
        )
        self.buffer.clear()
        return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Сервис 3: приёмник answers -> Iceberg")
    parser.add_argument("--expect", type=int, default=0, help="выйти, когда в таблице столько вакансий")
    parser.add_argument("--batch", type=int, default=10)
    parser.add_argument("--wait", type=float, default=60.0, help="максимум секунд держать неполную пачку")
    parser.add_argument("--recreate", action="store_true")
    parser.add_argument("--idle-exit", type=float, default=0.0)
    parser.add_argument("--log", type=Path)
    parser.add_argument("--pid", type=Path)
    args = parser.parse_args()
    stdout_utf8()
    write_pid(args.pid)
    s = Settings()
    log = RunLog(args.log)

    table = answers_table(catalog(s), recreate=args.recreate)
    sink = Sink(table, log)
    log(f"[sink] {snapshot_line(table)}; vacancies already stored: {len(sink.known)}")
    consumer = Consumer(
        {
            "bootstrap.servers": s.bootstrap,
            "group.id": GROUP_SINK,
            "client.id": "hw7-sink",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )

    def on_assign(c: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in c.committed(partitions, timeout=10):
            start = "none, reading from the beginning" if tp.offset < 0 else str(tp.offset)
            log(f"[sink] assigned {tp.topic}[{tp.partition}], group {GROUP_SINK} committed offset: {start}")

    consumer.subscribe([TOPIC_ANSWERS], on_assign=on_assign)
    last_message = time.monotonic()
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    raise KafkaException(msg.error())
                last_message = time.monotonic()
                sink.add(msg, Answer.decode(msg.value() or b""))
            if sink.due(args.batch, args.wait):
                sink.flush(consumer)
            if args.expect and len(sink.known) >= args.expect and not sink.buffer:
                log(f"[sink] table has {len(sink.known)} vacancies (expected {args.expect}), exiting")
                break
            if args.idle_exit and msg is None and time.monotonic() - last_message > args.idle_exit:
                log(f"[sink] no messages for {args.idle_exit:.0f} s, exiting")
                break
    except KeyboardInterrupt:
        log("[sink] interrupted")
    finally:
        sink.flush(consumer)
        log(f"[sink] skipped as already stored: {sink.skipped}")
        consumer.close()


if __name__ == "__main__":
    main()
