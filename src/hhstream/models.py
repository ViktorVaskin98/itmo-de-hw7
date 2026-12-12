import argparse
import statistics
from collections import Counter

import pandas as pd

from hhstream.batch import FIELDS, select
from hhstream.decider import Decider
from hhstream.lake import catalog
from hhstream.reference import format_reference, grade_reference
from hhstream.settings import SILVER, Settings


def pilot_set(size: int, offset: int) -> pd.DataFrame:
    silver = catalog().load_table(SILVER).scan(selected_fields=FIELDS).to_pandas()
    ordered, _ = select(silver, offset + size)
    return ordered.iloc[offset:].reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Выбор модели: пилот на вакансиях вне батча потока")
    parser.add_argument("--models", nargs="+", required=True)
    parser.add_argument("--size", type=int, default=30)
    s = Settings()
    parser.add_argument("--offset", type=int, default=s.batch_size)
    args = parser.parse_args()

    pilot = pilot_set(args.size, args.offset)
    pilot["grade_ref"] = [grade_reference(n, e) for n, e in zip(pilot.name, pilot.experience, strict=True)]
    pilot["format_ref"] = [
        format_reference(f"{n}\n{d}", sch)
        for n, d, sch in zip(pilot.name, pilot.description, pilot.schedule, strict=True)
    ]
    print(
        f"[models] pilot: {len(pilot)} vacancies after the stream batch "
        f"(positions {args.offset}..{args.offset + len(pilot) - 1}), "
        f"published {pilot.published_at.min()} .. {pilot.published_at.max()}"
    )
    print(f"[models] reference grade (title + hh experience): {dict(Counter(pilot.grade_ref))}")
    print(f"[models] reference format (keywords + hh schedule): {dict(Counter(pilot.format_ref))}")

    summary = []
    for model in args.models:
        decider = Decider(s.ollama, model)
        load = decider.warm_up()
        rows = []
        for v in pilot.itertuples():
            d = decider.decide(v.name, v.description)
            assert d.grade is not None and d.work_format is not None
            rows.append((d.grade.label, d.format_label, d.grade.confidence, d.work_format.confidence, d.seconds))
        decider.close()
        grades, formats, gconf, fconf, secs = zip(*rows, strict=True)
        grade_hit = sum(g == r for g, r in zip(grades, pilot.grade_ref, strict=True))
        format_hit = sum(f == r for f, r in zip(formats, pilot.format_ref, strict=True))
        print(f"\n[models] {model}: first call (load) {load:.1f} s")
        n = len(pilot)
        mean, median = statistics.mean(secs), statistics.median(secs)
        print(f"  seconds per vacancy: mean={mean:.2f}, median={median:.2f}, max={max(secs):.2f}")
        print(f"  grade:  {dict(Counter(grades))}, agrees with reference {grade_hit}/{n}")
        print(f"  format: {dict(Counter(formats))}, agrees with reference {format_hit}/{n}")
        print(f"  mean confidence: grade {statistics.mean(gconf):.2f}, format {statistics.mean(fconf):.2f}")
        summary.append((model, statistics.mean(secs), grade_hit, format_hit))
        pilot[f"grade:{model}"] = grades
        pilot[f"format:{model}"] = formats

    print("\n[models] summary")
    print(f"  {'model':32} {'s/vacancy':>9} {'grade ok':>8} {'format ok':>9}")
    for model, sec, g, f in summary:
        print(f"  {model:32} {sec:9.2f} {g:5}/{len(pilot)} {f:6}/{len(pilot)}")
    out = s.results / "model_pilot.csv"
    s.results.mkdir(parents=True, exist_ok=True)
    pilot.drop(columns=["description"]).to_csv(out, index=False, encoding="utf-8")
    print(f"[models] per-vacancy answers: {out.relative_to(s.results.parent).as_posix()}")


if __name__ == "__main__":
    main()
