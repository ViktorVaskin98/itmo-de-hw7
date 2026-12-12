import json
from collections import Counter
from typing import Any

import pandas as pd
from confluent_kafka import Consumer, TopicPartition

from hhstream.lake import ANSWER_COLUMNS, catalog, when
from hhstream.reference import format_reference, grade_reference
from hhstream.settings import ANSWERS, TOPIC_ANSWERS, TOPIC_VACANCIES, Settings


def read_topic(s: Settings, topic: str) -> list[tuple[int, dict[str, Any]]]:
    consumer = Consumer({"bootstrap.servers": s.bootstrap, "group.id": "hw7-verify", "enable.auto.commit": False})
    consumer.list_topics(topic, timeout=10)
    low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    consumer.assign([TopicPartition(topic, 0, low)])
    out: list[tuple[int, dict[str, Any]]] = []
    while len(out) < high - low:
        msg = consumer.poll(5.0)
        if msg is None:
            break
        if msg.error():
            raise RuntimeError(msg.error())
        out.append((msg.offset() or 0, json.loads(msg.value() or b"{}")))
    consumer.close()
    return out


def main() -> None:
    s = Settings()
    batch = pd.read_json(s.batch_file, lines=True, dtype={"vacancy_id": "int64"})
    sent = set(batch.vacancy_id)

    vacancies = read_topic(s, TOPIC_VACANCIES)
    answers = read_topic(s, TOPIC_ANSWERS)
    v_ids = Counter(int(p["vacancy_id"]) for _, p in vacancies)
    a_ids = Counter(int(p["vacancy_id"]) for _, p in answers)
    print(f"[verify] batch: {len(batch)} vacancies, unique ids {len(sent)}")
    print(
        f"[verify] topic {TOPIC_VACANCIES}: {len(vacancies)} messages, unique ids {len(v_ids)}, "
        f"same set as batch={set(v_ids) == sent}"
    )
    repeated = {k: c for k, c in a_ids.items() if c > 1}
    print(
        f"[verify] topic {TOPIC_ANSWERS}: {len(answers)} messages, unique ids {len(a_ids)}, "
        f"ids answered more than once: {len(repeated)} {repeated if repeated else ''}"
    )
    for vid in repeated:
        for off, p in answers:
            if p["vacancy_id"] == vid:
                print(f"    offset {off}: {p}")

    table = catalog(s).load_table(ANSWERS)
    df = table.scan().to_pandas()
    ids = Counter(df.vacancy_id)
    dupes = {k: c for k, c in ids.items() if c > 1}
    missing = sorted(sent - set(ids))
    extra = sorted(set(ids) - sent)
    print(f"\n[verify] iceberg {ANSWERS}: rows={len(df)}, unique vacancy_id={len(ids)}")
    print(f"[verify] duplicates by vacancy_id: {len(dupes)} {dupes if dupes else ''}")
    print(f"[verify] sent but not in iceberg: {len(missing)} {missing if missing else ''}")
    print(f"[verify] in iceberg but not sent: {len(extra)} {extra if extra else ''}")
    print(f"[verify] columns: {list(df.columns)}")
    print(f"[verify] columns equal to answer message fields: {list(df.columns) == ANSWER_COLUMNS}")
    history = table.history()
    print(
        f"[verify] snapshots: {len(history)}, first {when(history[0].timestamp_ms)}, "
        f"last {when(history[-1].timestamp_ms)}"
    )
    files = table.inspect.files().num_rows
    print(f"[verify] data files: {files}")
    print(f"[verify] models: {dict(Counter(df.model))}")
    print(f"\n[verify] grade: {dict(Counter(df.grade))}")
    print(f"[verify] work_format: {dict(Counter(df.work_format))}")
    print(f"[verify] chunks per vacancy: {dict(sorted(Counter(df.chunks).items()))}")

    merged = df.merge(batch, on="vacancy_id")
    merged["grade_ref"] = [grade_reference(n, e) for n, e in zip(merged.name, merged.experience, strict=True)]
    merged["format_ref"] = [
        format_reference(f"{n}\n{d}", sch)
        for n, d, sch in zip(merged.name, merged.description, merged.schedule, strict=True)
    ]
    print("\n[verify] grade vs reference (title + hh experience), rows = model:")
    print(pd.crosstab(merged.grade, merged.grade_ref, margins=True).to_string())
    print("\n[verify] work_format vs reference (keywords + hh schedule), rows = model:")
    print(pd.crosstab(merged.work_format, merged.format_ref, margins=True).to_string())
    print(
        f"[verify] agreement: grade {(merged.grade == merged.grade_ref).sum()}/{len(merged)}, "
        f"format {(merged.work_format == merged.format_ref).sum()}/{len(merged)}"
    )

    out = s.results / "answers.csv"
    s.results.mkdir(parents=True, exist_ok=True)
    df.sort_values(["answered_at", "vacancy_id"])[ANSWER_COLUMNS].to_csv(out, index=False, encoding="utf-8")
    back = pd.read_csv(out, encoding="utf-8")
    print(f"\n[verify] exported results/{out.name}: {len(back)} rows, columns {list(back.columns)}")
    print(back.head(5).to_string())
    ok = len(df) == len(sent) and not dupes and not missing and not extra
    print(
        f"\n[verify] RESULT: {'OK' if ok else 'PROBLEMS'} — {len(ids)} of {len(sent)} vacancies, "
        f"{len(dupes)} duplicates"
    )


if __name__ == "__main__":
    main()
