import argparse
import json
import statistics
from collections import Counter
from dataclasses import dataclass

import pandas as pd

from hhstream.decider import FORMAT_LABELS, Choice, Decider, chunks, merge_confident
from hhstream.reference import FORMAT_WORDS, format_reference
from hhstream.settings import Settings


@dataclass(frozen=True)
class Run:
    label: str
    seconds: float
    parts: int
    tokens: int
    confidence: float


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Проверка на самых длинных вакансиях: формат по целому тексту и по частям"
    )
    parser.add_argument("--top", type=int, default=20)
    parser.add_argument("--sizes", type=int, nargs="+", default=[1500, 800])
    args = parser.parse_args()
    s = Settings()

    batch = pd.read_json(s.batch_file, lines=True, dtype={"vacancy_id": "int64"})
    batch["length"] = batch["description"].str.len()
    longest = batch.nlargest(args.top, "length").reset_index(drop=True)
    print(
        f"[longtest] model {s.model}; {len(longest)} longest of {len(batch)} batch vacancies: "
        f"{longest.length.min()}..{longest.length.max()} chars, median {int(longest.length.median())}"
    )
    print("[longtest] question: work format only (office / hybrid / remote / not stated)")

    decider = Decider(s.ollama, s.model)
    print(f"[longtest] warm-up {decider.warm_up():.1f} s")
    variants = [("whole", 0), *[(f"chunks{size}", size) for size in args.sizes]]
    results: dict[str, list[Run]] = {v: [] for v, _ in variants}
    parts: dict[str, list[list[Choice]]] = {v: [] for v, _ in variants}
    per_chunk: list[dict[str, object]] = []
    for v in longest.itertuples():
        for variant, size in variants:
            d = decider.decide(v.name, v.description, size, grade=False)
            assert d.work_format is not None
            results[variant].append(
                Run(
                    d.format_label,
                    d.seconds,
                    len(d.parts),
                    sum(p.input_tokens for p in d.parts),
                    d.work_format.confidence,
                )
            )
            parts[variant].append([p.work_format for p in d.parts if p.work_format is not None])
            if size:
                for i, (piece, part) in enumerate(zip(chunks(v.description, size), d.parts, strict=True)):
                    assert part.work_format is not None
                    per_chunk.append(
                        {
                            "vacancy_id": v.vacancy_id,
                            "variant": variant,
                            "part": i + 1,
                            "of": len(d.parts),
                            "chars": len(piece),
                            "answer": part.work_format.label,
                            "confidence": round(part.work_format.confidence, 3),
                        }
                    )

    reference = [format_reference(f"{v.name}\n{v.description}", v.schedule) for v in longest.itertuples()]
    whole = results["whole"]
    print("\n[longtest] per vacancy (format answer, seconds):")
    header = f"  {'vacancy_id':>10} {'chars':>5} {'tokens':>6} {'reference':>10} | " + " | ".join(
        f"{name:>22}" for name, _ in variants
    )
    print(header)
    for i, v in enumerate(longest.itertuples()):
        cells = " | ".join(
            f"{results[name][i].label:>10} {results[name][i].parts:>2}p {results[name][i].seconds:6.1f}s"
            for name, _ in variants
        )
        print(f"  {v.vacancy_id:>10} {v.length:>5} {whole[i].tokens:>6} {reference[i]:>10} | {cells}")

    print("\n[longtest] summary")
    base_time = sum(r.seconds for r in whole)
    for name, _ in variants:
        runs = results[name]
        changed = sum(a.label != b.label for a, b in zip(runs, whole, strict=True))
        agree = sum(r.label == ref for r, ref in zip(runs, reference, strict=True))
        total = sum(r.seconds for r in runs)
        print(
            f"  {name:9}: answers {dict(Counter(r.label for r in runs))}; changed vs whole {changed}/{len(runs)}; "
            f"agrees with keywords {agree}/{len(runs)}; time {total:.1f} s "
            f"(x{total / base_time:.2f} of whole), mean parts {statistics.mean(r.parts for r in runs):.1f}"
        )
    for name, _ in variants[1:]:
        moves = Counter(
            f"{a.label} -> {b.label}" for a, b in zip(whole, results[name], strict=True) if a.label != b.label
        )
        print(f"  changes whole -> {name}: {dict(moves)}")

    print("\n[longtest] other merge rule: the most confident part that states a format (not 'none')")
    alt: dict[str, list[str]] = {}
    for name, _ in variants[1:]:
        alt[name] = [FORMAT_LABELS[merge_confident(p).label] for p in parts[name]]
        changed = sum(a != w.label for a, w in zip(alt[name], whole, strict=True))
        agree = sum(a == ref for a, ref in zip(alt[name], reference, strict=True))
        print(f"  {name:9}: changed vs whole {changed}/{len(whole)}; agrees with keywords {agree}/{len(whole)}")

    print("\n[longtest] vacancies where the answers differ, with format words in the text:")
    for i, v in enumerate(longest.itertuples()):
        answers = {name: results[name][i].label for name, _ in variants} | {
            f"{n}/confident": a[i] for n, a in alt.items()
        }
        if len(set(answers.values())) == 1:
            continue
        print(f"  {v.vacancy_id} ({v.length} chars, hh schedule '{v.schedule}'): {answers}")
        for name, _ in variants[1:]:
            labels = ", ".join(f"{c.label} {c.confidence:.2f}" for c in parts[name][i])
            print(f"    {name} parts: {labels}")
        for m in FORMAT_WORDS.finditer(v.description):
            left = v.description[max(0, m.start() - 60) : m.start()].replace("\n", " ")
            right = v.description[m.start() : m.end() + 50].replace("\n", " ")
            print(f"    @{m.start():>5}: ...{left}{right}...")

    out = s.results / "longtest.jsonl"
    s.results.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for i, v in enumerate(longest.itertuples()):
            record = {
                "vacancy_id": int(v.vacancy_id),
                "chars": int(v.length),
                "reference": reference[i],
                **{f"{name}_answer": results[name][i].label for name, _ in variants},
                **{f"{name}_seconds": round(results[name][i].seconds, 2) for name, _ in variants},
                **{f"{name}_parts": results[name][i].parts for name, _ in variants},
            }
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    pd.DataFrame(per_chunk).to_csv(s.results / "longtest_chunks.csv", index=False, encoding="utf-8")
    print(f"[longtest] details: results/{out.name}, results/longtest_chunks.csv")
    decider.close()


if __name__ == "__main__":
    main()
