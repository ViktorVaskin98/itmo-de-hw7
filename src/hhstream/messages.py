import json
from dataclasses import asdict, dataclass
from datetime import datetime
from functools import cache
from pathlib import Path
from typing import Any, Self

from jsonschema import Draft202012Validator

from hhstream.settings import Settings


def now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


@cache
def validator(name: str, schemas: Path | None = None) -> Draft202012Validator:
    folder = schemas or Settings().schemas
    schema = json.loads((folder / f"{name}.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def check(name: str, payload: dict[str, Any]) -> None:
    errors = sorted(validator(name).iter_errors(payload), key=lambda e: list(e.path))
    if errors:
        details = "; ".join(f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}" for e in errors)
        raise ValueError(f"{name} message does not match schema: {details}")


@dataclass(frozen=True)
class Vacancy:
    vacancy_id: int
    name: str
    description: str
    sent_at: str
    published_at: str

    SCHEMA = "vacancy"

    def encode(self) -> bytes:
        payload = asdict(self)
        check(self.SCHEMA, payload)
        return json.dumps(payload, ensure_ascii=False).encode("utf-8")

    @classmethod
    def decode(cls, raw: bytes) -> Self:
        payload = json.loads(raw)
        check(cls.SCHEMA, payload)
        return cls(**payload)


@dataclass(frozen=True)
class Answer:
    vacancy_id: int
    grade: str
    work_format: str
    model: str
    answered_at: str
    grade_confidence: float
    work_format_confidence: float
    chunks: int

    SCHEMA = "answer"

    def encode(self) -> bytes:
        payload = asdict(self)
        check(self.SCHEMA, payload)
        return json.dumps(payload, ensure_ascii=False).encode("utf-8")

    @classmethod
    def decode(cls, raw: bytes) -> Self:
        payload = json.loads(raw)
        check(cls.SCHEMA, payload)
        return cls(**payload)


def key(vacancy_id: int) -> bytes:
    return str(vacancy_id).encode()
