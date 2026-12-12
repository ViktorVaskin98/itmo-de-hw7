import pytest

from hhstream.decider import Choice, chunks, merge_confident, merge_format, merge_grade


def fmt(label: str, p: float = 0.9) -> Choice:
    rest = (1 - p) / 3
    probs = {k: (p if k == label else rest) for k in ("office", "hybrid", "remote", "none")}
    return Choice(label, probs, p)


def test_short_text_is_one_chunk() -> None:
    assert chunks("короткий текст.", 100) == ["короткий текст."]
    assert chunks("x" * 500, 0) == ["x" * 500]


def test_chunks_respect_limit_and_keep_all_text() -> None:
    text = " ".join(f"Предложение номер {i} про обязанности и условия." for i in range(60))
    parts = chunks(text, 300)
    assert len(parts) > 1
    assert all(len(p) <= 300 for p in parts)
    assert "".join(parts).replace(" ", "") == text.replace(" ", "")


def test_chunks_cut_overlong_sentence() -> None:
    parts = chunks("а" * 1000, 400)
    assert [len(p) for p in parts] == [400, 400, 200]


def test_chunks_split_on_newlines() -> None:
    parts = chunks("Требования\n" + "опыт C++. " * 30 + "\nУсловия: гибрид", 200)
    assert parts[-1].endswith("гибрид")


@pytest.mark.parametrize(
    ("answers", "expected"),
    [
        (["none", "none", "remote"], "remote"),
        (["office", "none", "hybrid"], "hybrid"),
        (["office", "none"], "office"),
        (["none", "none"], "none"),
    ],
)
def test_merge_format_rule(answers: list[str], expected: str) -> None:
    assert merge_format([fmt(a) for a in answers]).label == expected


def test_merge_format_hybrid_vs_remote_takes_more_probable() -> None:
    assert merge_format([fmt("remote", 0.6), fmt("hybrid", 0.95)]).label == "hybrid"


def test_merge_grade_weights_by_confidence() -> None:
    sure = Choice("senior", {"junior": 0.0, "middle": 0.1, "senior": 0.9, "lead": 0.0}, 0.9)
    unsure = Choice("middle", {"junior": 0.2, "middle": 0.4, "senior": 0.3, "lead": 0.1}, 0.1)
    merged = merge_grade([sure, unsure, unsure])
    assert merged.label == "senior"
    assert sum(merged.probabilities.values()) == pytest.approx(1.0)


def test_merge_confident_ignores_not_stated() -> None:
    answers = [fmt("none", 0.95), fmt("office", 0.88), fmt("hybrid", 0.69)]
    assert merge_confident(answers).label == "office"
    assert merge_confident([fmt("none", 0.4), fmt("none", 0.7)]).confidence == 0.7
