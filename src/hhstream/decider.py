import re
import time
from collections.abc import Sequence
from dataclasses import dataclass, field

import httpx

GRADE_QUESTION = {
    "type": "choice",
    "instructions": "Какого уровня специалиста ищет работодатель в этой вакансии?",
    "criteria": {
        "junior": "junior: начинающий, стажёр, без опыта или с опытом до 1 года",
        "middle": "middle: самостоятельный разработчик, опыт 1-3 года",
        "senior": "senior: ведущий или старший разработчик, опыт от 3-5 лет, архитектура, менторство",
        "lead": "lead: руководитель команды, тимлид, техлид, управляет людьми",
    },
}
FORMAT_QUESTION = {
    "type": "choice",
    "instructions": "Где работает сотрудник: какой формат работы указан в тексте?",
    "criteria": {
        "office": "офис: работа в офисе или на территории работодателя",
        "hybrid": "гибрид: часть дней в офисе, часть удалённо",
        "remote": "удалённо: полностью удалённая работа из дома",
        "none": "не указано: в тексте нет сведений о формате работы",
    },
}
FORMAT_LABELS = {"office": "офис", "hybrid": "гибрид", "remote": "удалённо", "none": "не указано"}
SENTENCE_END = re.compile(r"(?<=[.!?;])\s+|\n+")


@dataclass(frozen=True)
class Choice:
    label: str
    probabilities: dict[str, float]
    confidence: float


@dataclass(frozen=True)
class ChunkAnswer:
    grade: Choice | None
    work_format: Choice | None
    seconds: float
    input_tokens: int


@dataclass(frozen=True)
class Decision:
    grade: Choice | None
    work_format: Choice | None
    parts: list[ChunkAnswer] = field(default_factory=list)

    @property
    def seconds(self) -> float:
        return sum(p.seconds for p in self.parts)

    @property
    def format_label(self) -> str:
        return FORMAT_LABELS[self.work_format.label] if self.work_format else ""


def chunks(text: str, max_chars: int) -> list[str]:
    if max_chars <= 0 or len(text) <= max_chars:
        return [text]
    pieces = [p for p in SENTENCE_END.split(text) if p and p.strip()]
    out: list[str] = []
    current = ""
    for piece in pieces:
        while len(piece) > max_chars:
            if current:
                out.append(current)
                current = ""
            out.append(piece[:max_chars])
            piece = piece[max_chars:]
        candidate = f"{current} {piece}".strip() if current else piece
        if len(candidate) > max_chars:
            out.append(current)
            current = piece
        else:
            current = candidate
    if current:
        out.append(current)
    return out


def merge_format(answers: Sequence[Choice]) -> Choice:
    for wanted in (("hybrid", "remote"), ("office",)):
        hits = [a for a in answers if a.label in wanted]
        if hits:
            return max(hits, key=lambda a: a.probabilities[a.label])
    return max(answers, key=lambda a: a.confidence)


def merge_confident(answers: Sequence[Choice]) -> Choice:
    stated = [a for a in answers if a.label != "none"]
    return max(stated or answers, key=lambda a: a.confidence)


def merge_grade(answers: Sequence[Choice]) -> Choice:
    weights = [max(a.confidence, 1e-3) for a in answers]
    total = sum(weights)
    labels = answers[0].probabilities.keys()
    mean = {k: sum(w * a.probabilities[k] for w, a in zip(weights, answers, strict=True)) / total for k in labels}
    best = max(mean, key=lambda k: mean[k])
    return Choice(best, mean, sum(w * a.confidence for w, a in zip(weights, answers, strict=True)) / total)


class Decider:
    def __init__(self, base_url: str, model: str, timeout: float = 600.0) -> None:
        self.model = model
        self.client = httpx.Client(base_url=base_url, timeout=timeout)

    def ask(self, state: str, grade: bool = True, work_format: bool = True) -> ChunkAnswer:
        questions: dict[str, object] = {}
        if grade:
            questions["grade"] = GRADE_QUESTION
        if work_format:
            questions["work_format"] = FORMAT_QUESTION
        t0 = time.perf_counter()
        response = self.client.post(
            "/v1/systemone", json={"model": self.model, "state": state, "questions": questions, "keep_alive": "30m"}
        )
        seconds = time.perf_counter() - t0
        response.raise_for_status()
        body = response.json()
        answers = body["answers"]

        def parse(name: str) -> Choice | None:
            if name not in answers:
                return None
            a = answers[name]
            return Choice(a["choice"], {k: float(v) for k, v in a["probabilities"].items()}, float(a["confidence"]))

        return ChunkAnswer(
            parse("grade"), parse("work_format"), seconds, int(body.get("usage", {}).get("input_tokens", 0))
        )

    def decide(
        self, name: str, description: str, max_chars: int = 0, grade: bool = True, work_format: bool = True
    ) -> Decision:
        parts = [
            self.ask(f"Вакансия: {name}\n\n{piece}", grade, work_format) for piece in chunks(description, max_chars)
        ]
        grades = [p.grade for p in parts if p.grade is not None]
        formats = [p.work_format for p in parts if p.work_format is not None]
        return Decision(
            merge_grade(grades) if grades else None,
            merge_format(formats) if formats else None,
            parts,
        )

    def warm_up(self) -> float:
        return self.ask("Вакансия: тест", work_format=False).seconds

    def close(self) -> None:
        self.client.close()
