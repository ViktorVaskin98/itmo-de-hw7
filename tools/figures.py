import json
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
RESULTS = ROOT / "results"
FIGS = ROOT / "report" / "figs"

ACC = "#1F4E79"
PAR = "#B45F06"
BAD = "#B3261E"
GOOD = "#2E7D32"
GREY = "#8A96A3"

plt.rcParams.update(
    {
        "font.family": "Calibri",
        "font.size": 10,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "grid.color": "#E3E8EE",
        "grid.linewidth": 0.6,
        "axes.edgecolor": "#9AA7B4",
    }
)


def events() -> list[dict[str, object]]:
    path = LOGS / "decision_events.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def kill_and_restart(ev: list[dict[str, object]]) -> tuple[datetime, datetime]:
    pids = list(dict.fromkeys(e["pid"] for e in ev))
    first = [e for e in ev if e["pid"] == pids[0] and e["kind"] == "answer"]
    second = next(e for e in ev if e["pid"] == pids[1] and e["kind"] == "assign")
    return datetime.fromisoformat(str(first[-1]["answered_at"])), datetime.fromisoformat(str(second["ts"]))


def lag_figure() -> None:
    lag = pd.read_csv(LOGS / "lag.tsv", sep="\t", parse_dates=["ts"])
    dec = lag[lag.group == "hw7-decision"].copy()
    sink = lag[lag.group == "hw7-sink"].copy()
    ev = events()
    stop, restart = kill_and_restart(ev)

    fig, ax = plt.subplots(figsize=(9.6, 3.6), dpi=200)
    ax.axvspan(stop, restart, color=BAD, alpha=0.08, lw=0)
    ax.step(dec.ts, dec.lag, where="post", color=ACC, lw=1.8, label="лаг hw7-decision (топик vacancies)")
    ax.step(sink.ts, sink.lag, where="post", color=PAR, lw=1.2, label="лаг hw7-sink (топик answers)")
    ax.plot(
        dec.ts,
        dec.log_end_offset - dec.iceberg_rows,
        color=GREY,
        lw=1.0,
        ls="--",
        label="в Kafka, но ещё не в Iceberg",
    )
    idle = dec[dec.active == 0]
    ax.scatter(idle.ts, idle.lag, s=10, color=BAD, zorder=3, label="у группы нет активного потребителя")
    ax.text(stop, ax.get_ylim()[1] * 0.95, " сервис модели\n остановлен", color=BAD, fontsize=8, va="top")
    ax.set_ylabel("сообщений")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax.legend(loc="upper right", fontsize=8, frameon=False)
    fig.tight_layout()
    fig.savefig(FIGS / "lag.png")
    plt.close(fig)


def speed_figure() -> None:
    ev = [e for e in events() if e["kind"] == "answer"]
    times = pd.to_datetime([str(e["answered_at"]) for e in ev])
    secs = [float(str(e["seconds"])) for e in ev]
    offsets = [int(str(e["offset"])) for e in ev]
    stop, restart = kill_and_restart(events())

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9.6, 3.2), dpi=200, gridspec_kw={"width_ratios": [1.3, 1]})
    a1.axvspan(stop, restart, color=BAD, alpha=0.08, lw=0)
    a1.plot(times, range(1, len(times) + 1), color=ACC, lw=1.8)
    a1.set_ylabel("ответов в топике answers")
    a1.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    a1.set_title("накопленное число ответов", fontsize=10)
    chunks = [int(str(e["chunks"])) for e in ev]
    palette = [GREY, ACC, GOOD, PAR, BAD]
    for n in sorted(set(chunks)):
        pick = [i for i, c in enumerate(chunks) if c == n]
        a2.scatter(
            [offsets[i] for i in pick],
            [secs[i] for i in pick],
            s=10,
            color=palette[min(n, len(palette)) - 1],
            label=str(n),
        )
    a2.legend(
        title="частей",
        title_fontsize=8,
        fontsize=8,
        frameon=False,
        ncol=5,
        loc="upper right",
        columnspacing=0.6,
        handletextpad=0.1,
    )
    a2.set_xlabel("offset в топике vacancies")
    a2.set_ylabel("секунд на вакансию")
    a2.set_title("время сервиса на одну вакансию", fontsize=10)
    fig.tight_layout()
    fig.savefig(FIGS / "speed.png")
    plt.close(fig)


def longtest_figure() -> None:
    rows = [json.loads(line) for line in (RESULTS / "longtest.jsonl").read_text(encoding="utf-8").splitlines()]
    df = pd.DataFrame(rows).sort_values("chars")
    variants = [c[: -len("_seconds")] for c in df.columns if c.endswith("_seconds")]
    colors = {variants[0]: GREY, variants[1]: ACC, variants[-1]: PAR}
    fig, ax = plt.subplots(figsize=(9.6, 3.0), dpi=200)
    for v in variants:
        label = "целиком" if v == "whole" else f"части по {v.removeprefix('chunks')} символов"
        ax.plot(df.chars, df[f"{v}_seconds"], marker="o", ms=3.5, lw=1.2, color=colors.get(v, GOOD), label=label)
    ax.set_xlabel("длина описания, символов")
    ax.set_ylabel("секунд на вакансию")
    ax.legend(fontsize=8, frameon=False)
    fig.tight_layout()
    fig.savefig(FIGS / "longtest.png")
    plt.close(fig)


def main() -> None:
    FIGS.mkdir(parents=True, exist_ok=True)
    longtest_figure()
    lag_figure()
    speed_figure()
    print("figures:", ", ".join(p.name for p in sorted(FIGS.glob("*.png"))))


if __name__ == "__main__":
    main()
