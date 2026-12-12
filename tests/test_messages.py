import datetime as dt
import json

import pandas as pd
import pytest

from hhstream.batch import select
from hhstream.messages import Answer, Vacancy
from hhstream.reference import format_reference, grade_reference


def answer(**override: object) -> Answer:
    base = dict(
        vacancy_id=1,
        grade="senior",
        work_format="удалённо",
        model="d3:2b",
        answered_at="2026-12-12T10:00:00",
        grade_confidence=0.7,
        work_format_confidence=0.9,
        chunks=2,
    )
    return Answer(**(base | override))  # type: ignore[arg-type]


def test_vacancy_roundtrip() -> None:
    v = Vacancy(107279270, "C++ Developer", "Описание", "2026-12-12T10:00:00", "2024-09-14")
    assert Vacancy.decode(v.encode()) == v


def test_answer_roundtrip_keeps_cyrillic() -> None:
    raw = answer().encode()
    assert "удалённо" in raw.decode("utf-8")
    assert Answer.decode(raw) == answer()


@pytest.mark.parametrize(
    "bad",
    [
        {"grade": "unknown"},
        {"work_format": "удаленно"},
        {"answered_at": "12.12.2026"},
        {"grade_confidence": 1.5},
        {"chunks": 0},
    ],
)
def test_answer_schema_rejects(bad: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        answer(**bad).encode()


def test_vacancy_schema_rejects_extra_field() -> None:
    payload = json.loads(Vacancy(1, "n", "d", "2026-12-12T10:00:00", "2024-09-14").encode()) | {"salary": 1}
    with pytest.raises(ValueError):
        Vacancy.decode(json.dumps(payload).encode())


def test_select_orders_and_keeps_first_of_equal_descriptions() -> None:
    day = dt.date
    silver = pd.DataFrame(
        {
            "vacancy_id": [10, 11, 12, 13, 14],
            "published_at": [day(2024, 9, 1), day(2024, 9, 2), day(2024, 9, 2), day(2024, 9, 3), day(2024, 8, 1)],
            "description": ["a", "b", "a", "c", "b"],
        }
    )
    batch, stats = select(silver, 10)
    assert batch.vacancy_id.tolist() == [13, 12, 11]
    assert stats["dropped_as_duplicates"] == 2


def test_references() -> None:
    assert grade_reference("Team Lead C++", "От 3 до 6 лет") == "lead"
    assert grade_reference("Программист C++", "Нет опыта") == "junior"
    assert format_reference("работа в офисе", "Полный день") == "офис"
    assert format_reference("гибридный график", "Полный день") == "гибрид"
    assert format_reference("стек C++", "Удаленная работа") == "удалённо"
    assert format_reference("стек C++", "Полный день") == "не указано"
