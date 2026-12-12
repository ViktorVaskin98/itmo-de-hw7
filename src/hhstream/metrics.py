import argparse
import json
import statistics
from datetime import datetime
from pathlib import Path

import pandas as pd

from hhstream.settings import GROUP_DECISION, GROUP_SINK


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def main() -> None:
    parser = argparse.ArgumentParser(description="Скорость, лаг и проверка перезапуска по журналам потока")
    parser.add_argument("--events", type=Path, default=Path("logs/decision_events.jsonl"))
    parser.add_argument("--lag", type=Path, default=Path("logs/lag.tsv"))
    args = parser.parse_args()

    events = [json.loads(line) for line in args.events.read_text(encoding="utf-8").splitlines() if line.strip()]
    pids = list(dict.fromkeys(e["pid"] for e in events))
    answers = [e for e in events if e["kind"] == "answer"]
    print(f"[metrics] decision service runs (pid): {pids}, answers: {len(answers)}")

    runs = []
    for n, pid in enumerate(pids, 1):
        run = [e for e in answers if e["pid"] == pid]
        assign = next(e for e in events if e["pid"] == pid and e["kind"] == "assign")
        start = ts(assign["ts"])
        first, last = run[0], run[-1]
        span = (ts(last["answered_at"]) - start).total_seconds()
        runs.append((run, start, ts(last["answered_at"])))
        committed = "none" if assign["committed"] < 0 else assign["committed"]
        print(
            f"[metrics] run {n} (pid {pid}): started {start:%H:%M:%S}, committed offset at start {committed}, "
            f"offsets {first['offset']}..{last['offset']} ({len(run)} answers), "
            f"last answer {last['answered_at'][11:]}, "
            f"{span / 60:.1f} min, {len(run) / span * 60:.2f} vacancies/min"
        )
    if len(runs) > 1:
        for (prev, _, prev_end), (nxt, _, _) in zip(runs, runs[1:], strict=False):
            gap = (ts(nxt[0]["answered_at"]) - prev_end).total_seconds()
            print(
                f"[metrics] restart: last offset of previous run {prev[-1]['offset']}, first offset of next run "
                f"{nxt[0]['offset']}, gap between answers {gap:.0f} s (service down + model warm-up)"
            )

    offsets = [e["offset"] for e in answers]
    repeated = sorted({o for o in offsets if offsets.count(o) > 1})
    expected = set(range(min(offsets), max(offsets) + 1))
    print(
        f"[metrics] offsets answered: {len(set(offsets))} unique of {len(expected)} expected "
        f"({min(offsets)}..{max(offsets)}), answered twice: {repeated if repeated else 'none'}, "
        f"gaps: {sorted(expected - set(offsets)) or 'none'}"
    )

    secs = [e["seconds"] for e in answers]
    active = sum((end - start).total_seconds() for _, start, end in runs)
    print(
        f"[metrics] seconds per vacancy: mean {statistics.mean(secs):.1f}, median {statistics.median(secs):.1f}, "
        f"p90 {sorted(secs)[int(0.9 * len(secs)) - 1]:.1f}, max {max(secs):.1f}"
    )
    print(
        f"[metrics] average speed while the service was up: {len(answers)} / {active / 60:.1f} min = "
        f"{len(answers) / active * 60:.2f} vacancies/min"
    )
    total = (ts(answers[-1]["answered_at"]) - ts(answers[0]["sent_at"])).total_seconds()
    print(
        f"[metrics] wall clock from first sent_at to last answer: {total / 60:.1f} min "
        f"= {len(answers) / total * 60:.2f} vacancies/min including the stop"
    )
    per_minute = pd.Series(1, index=pd.to_datetime([e["answered_at"] for e in answers])).resample("1min").sum()
    print(f"[metrics] answers per clock minute: {per_minute.tolist()}")
    wait = [(ts(e["started_at"]) - ts(e["sent_at"])).total_seconds() for e in answers]
    print(
        f"[metrics] time in topic before the model took the vacancy: min {min(wait):.0f} s, "
        f"median {statistics.median(wait):.0f} s, max {max(wait):.0f} s"
    )

    if args.lag.exists():
        lag = pd.read_csv(args.lag, sep="\t", parse_dates=["ts"])
        dec = lag[lag.group == GROUP_DECISION]
        sink = lag[lag.group == GROUP_SINK]
        print(
            f"\n[metrics] lag samples (kafka-consumer-groups.sh): {len(dec)} for {GROUP_DECISION}, {len(sink)} for "
            f"{GROUP_SINK}, every ~{dec.ts.diff().dt.total_seconds().median():.0f} s"
        )
        print(
            f"[metrics] {GROUP_DECISION}: max lag {int(dec.lag.max())}, mean lag {dec.lag.mean():.1f}, "
            f"samples with no active consumer {int((dec.active == 0).sum())}"
        )
        print(f"[metrics] {GROUP_SINK}: max lag {int(sink.lag.max())}, mean lag {sink.lag.mean():.1f}")
        end_to_end = dec.log_end_offset - dec.iceberg_rows
        print(
            f"[metrics] vacancies in kafka minus rows in iceberg: max {int(end_to_end.max())}, "
            f"mean {end_to_end.mean():.1f}"
        )
        show = dec[["ts", "current_offset", "log_end_offset", "lag", "active", "iceberg_rows"]]
        step = max(1, len(show) // 25)
        print(f"[metrics] {GROUP_DECISION} lag, every {step}-th sample:")
        print(show.iloc[::step].to_string(index=False))


if __name__ == "__main__":
    main()
