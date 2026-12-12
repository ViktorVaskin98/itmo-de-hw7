import argparse
import re
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from hhstream.lake import catalog
from hhstream.runlog import stdout_utf8, write_pid
from hhstream.settings import ANSWERS, GROUP_DECISION, GROUP_SINK, Settings

ROW = re.compile(r"^(\S+)\s+(\S+)\s+(\d+)\s+(\S+)\s+(\d+)\s+(\S+)\s+(\S+)")
GROUPS_TOOL = "/opt/kafka/bin/kafka-consumer-groups.sh"


@dataclass(frozen=True)
class GroupLag:
    group: str
    topic: str
    current: int | None
    end: int
    lag: int | None
    active: bool


def describe(container: str, groups: list[str]) -> str:
    cmd = ["docker", "exec", container, GROUPS_TOOL, "--bootstrap-server", "kafka:19092", "--describe"]
    for g in groups:
        cmd += ["--group", g]
    done = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60)
    return (done.stdout + done.stderr).strip()


def parse(output: str) -> list[GroupLag]:
    rows = []
    for line in output.splitlines():
        m = ROW.match(line.strip())
        if not m or m.group(1) == "GROUP":
            continue
        group, topic, _, current, end, lag, consumer = m.groups()
        rows.append(
            GroupLag(
                group,
                topic,
                None if current == "-" else int(current),
                int(end),
                None if lag == "-" else int(lag),
                consumer != "-",
            )
        )
    return rows


def iceberg_count(s: Settings) -> int | None:
    try:
        table = catalog(s).load_table(ANSWERS)
        if table.current_snapshot() is None:
            return 0
        return len(table.scan(selected_fields=("vacancy_id",)).to_arrow())
    except Exception:
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Лаг групп по kafka-consumer-groups.sh раз в N секунд")
    parser.add_argument("--every", type=float, default=10.0)
    parser.add_argument("--container", default="hw7-kafka")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--raw", type=Path)
    parser.add_argument("--pid", type=Path)
    args = parser.parse_args()
    stdout_utf8()
    write_pid(args.pid)
    s = Settings()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    if not args.out.exists():
        args.out.write_text(
            "ts\tgroup\ttopic\tcurrent_offset\tlog_end_offset\tlag\tactive\ticeberg_rows\n", encoding="utf-8"
        )
    while True:
        t0 = time.monotonic()
        ts = datetime.now().isoformat(timespec="seconds")
        output = describe(args.container, [GROUP_DECISION, GROUP_SINK])
        rows = parse(output)
        stored = iceberg_count(s)
        with args.out.open("a", encoding="utf-8") as f:
            for r in rows:
                f.write(
                    f"{ts}\t{r.group}\t{r.topic}\t{'' if r.current is None else r.current}\t{r.end}\t"
                    f"{'' if r.lag is None else r.lag}\t{int(r.active)}\t{'' if stored is None else stored}\n"
                )
        if args.raw is not None:
            with args.raw.open("a", encoding="utf-8") as f:
                f.write(f"### {ts}\n{output}\n\n")
        summary = ", ".join(f"{r.group}: lag={r.lag} active={r.active}" for r in rows)
        print(f"{ts} {summary}; iceberg rows={stored}", flush=True)
        time.sleep(max(0.0, args.every - (time.monotonic() - t0)))


if __name__ == "__main__":
    main()
