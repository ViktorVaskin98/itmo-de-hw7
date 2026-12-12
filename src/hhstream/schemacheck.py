import json

from hhstream.messages import Answer, Vacancy, check, now_iso
from hhstream.settings import Settings


def main() -> None:
    s = Settings()
    row = json.loads(s.batch_file.read_text(encoding="utf-8").splitlines()[0])
    vacancy = Vacancy(row["vacancy_id"], row["name"], row["description"], now_iso(), row["published_at"])
    answer = Answer(row["vacancy_id"], "middle", "гибрид", "d3:2b", now_iso(), 0.81, 0.93, 2)
    print(f"[schema] vacancy message ok: {len(vacancy.encode())} bytes, sent_at={vacancy.sent_at}")
    print(f"[schema] answer message ok: {answer.encode().decode('utf-8')}")
    broken = [
        ("vacancy", {**json.loads(vacancy.encode()), "vacancy_id": "107279270"}),
        ("vacancy", {**json.loads(vacancy.encode()), "sent_at": "14.09.2024 19:05"}),
        ("answer", {**json.loads(answer.encode()), "grade": "unknown"}),
        ("answer", {**json.loads(answer.encode()), "work_format": "удаленно"}),
    ]
    for name, payload in broken:
        try:
            check(name, payload)
            print(f"[schema] {name}: NOT rejected")
        except ValueError as e:
            print(f"[schema] rejected as expected -> {e}")


if __name__ == "__main__":
    main()
