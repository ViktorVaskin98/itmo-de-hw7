import argparse
import time
from pathlib import Path

from confluent_kafka import OFFSET_INVALID, Consumer, KafkaException, Producer, TopicPartition

from hhstream.decider import Decider
from hhstream.messages import Answer, Vacancy, key, now_iso
from hhstream.runlog import RunLog, stdout_utf8, write_pid
from hhstream.settings import GROUP_DECISION, TOPIC_ANSWERS, TOPIC_VACANCIES, Settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Сервис 2: decision model — vacancies -> модель -> answers")
    parser.add_argument("--chunk-chars", type=int, default=0, help="размер части описания, 0 — целиком")
    parser.add_argument("--idle-exit", type=float, default=0.0, help="выйти, если столько секунд нет сообщений")
    parser.add_argument("--log", type=Path)
    parser.add_argument("--events", type=Path)
    parser.add_argument("--pid", type=Path)
    args = parser.parse_args()
    stdout_utf8()
    write_pid(args.pid)
    s = Settings()
    log = RunLog(args.log, args.events)

    decider = Decider(s.ollama, s.model)
    load = decider.warm_up()
    log(f"[decision] model {s.model} at {s.ollama} ready ({load:.1f} s), chunk_chars={args.chunk_chars}")

    consumer = Consumer(
        {
            "bootstrap.servers": s.bootstrap,
            "group.id": GROUP_DECISION,
            "client.id": "hw7-decision",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 900_000,
            "session.timeout.ms": 30_000,
        }
    )
    producer = Producer(
        {"bootstrap.servers": s.bootstrap, "client.id": "hw7-decision", "acks": "all", "enable.idempotence": True}
    )

    def on_assign(c: Consumer, partitions: list[TopicPartition]) -> None:
        committed = c.committed(partitions, timeout=10)
        for tp in committed:
            start = "earliest (no committed offset)" if tp.offset == OFFSET_INVALID else str(tp.offset)
            log(f"[decision] assigned {tp.topic}[{tp.partition}], group {GROUP_DECISION} committed offset: {start}")
            log.event(kind="assign", partition=tp.partition, committed=tp.offset)

    consumer.subscribe([TOPIC_VACANCIES], on_assign=on_assign)
    processed = 0
    last_message = time.monotonic()
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                if args.idle_exit and time.monotonic() - last_message > args.idle_exit:
                    log(f"[decision] no messages for {args.idle_exit:.0f} s, exiting")
                    break
                continue
            if msg.error():
                raise KafkaException(msg.error())
            last_message = time.monotonic()
            vacancy = Vacancy.decode(msg.value() or b"")
            offset = msg.offset() or 0
            started = now_iso()
            t0 = time.perf_counter()
            decision = decider.decide(vacancy.name, vacancy.description, args.chunk_chars)
            assert decision.grade is not None and decision.work_format is not None
            answer = Answer(
                vacancy_id=vacancy.vacancy_id,
                grade=decision.grade.label,
                work_format=decision.format_label,
                model=s.model,
                answered_at=now_iso(),
                grade_confidence=round(decision.grade.confidence, 4),
                work_format_confidence=round(decision.work_format.confidence, 4),
                chunks=len(decision.parts),
            )
            producer.produce(TOPIC_ANSWERS, key=key(answer.vacancy_id), value=answer.encode())
            if producer.flush(30) != 0:
                raise RuntimeError(f"answer for {answer.vacancy_id} not delivered")
            consumer.commit(message=msg, asynchronous=False)
            seconds = time.perf_counter() - t0
            processed += 1
            log(
                f"[decision] offset {offset:3} vacancy {vacancy.vacancy_id}: grade={answer.grade} "
                f"({answer.grade_confidence:.2f}), format={answer.work_format} ({answer.work_format_confidence:.2f}), "
                f"chunks={answer.chunks}, {seconds:.1f} s, committed {offset + 1}"
            )
            log.event(
                kind="answer",
                offset=offset,
                vacancy_id=vacancy.vacancy_id,
                sent_at=vacancy.sent_at,
                started_at=started,
                answered_at=answer.answered_at,
                seconds=round(seconds, 3),
                model_seconds=round(decision.seconds, 3),
                chunks=answer.chunks,
                input_tokens=sum(p.input_tokens for p in decision.parts),
            )
    except KeyboardInterrupt:
        log("[decision] interrupted")
    finally:
        log(f"[decision] processed in this run: {processed}")
        consumer.close()
        decider.close()


if __name__ == "__main__":
    main()
