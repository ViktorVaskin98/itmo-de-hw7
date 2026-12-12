import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    warehouse: Path = field(default_factory=lambda: Path(_env("HW7_WAREHOUSE", "C:/itmo/vk/task6/warehouse")).resolve())
    bootstrap: str = field(default_factory=lambda: _env("HW7_KAFKA", "127.0.0.1:9092"))
    ollama: str = field(default_factory=lambda: _env("HW7_OLLAMA", "http://127.0.0.1:11434"))
    model: str = field(default_factory=lambda: _env("HW7_MODEL", "d3:2b"))
    batch_size: int = field(default_factory=lambda: int(_env("HW7_BATCH", "150")))
    data: Path = ROOT / "data"
    results: Path = ROOT / "results"
    schemas: Path = ROOT / "schemas"

    @property
    def catalog_db(self) -> Path:
        return self.warehouse / "catalog.db"

    @property
    def batch_file(self) -> Path:
        return self.data / "batch.jsonl"


CATALOG = "hh"
SILVER = "silver.vacancies"
ANSWERS = "stream.vacancy_answers"
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "hw7-decision"
GROUP_SINK = "hw7-sink"
GRADES = ("junior", "middle", "senior", "lead")
FORMATS = ("офис", "гибрид", "удалённо", "не указано")
