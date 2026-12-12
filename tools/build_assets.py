import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from logrender import WIDE, WRAP, Block, blocks, render_block, write_snippet  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
REPORT = ROOT / "report"
SNIP = REPORT / "snippets"


def log(name: str) -> Path:
    return LOGS / f"{name}.txt"


UUID_TAIL = re.compile(r"-([0-9a-f]{4})[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def group_tables(lines: list[str]) -> list[str]:
    out: list[str] = []
    table: list[list[str]] = []

    def emit() -> None:
        if table:
            widths = [max(len(row[k]) for row in table if k < len(row)) for k in range(len(table[0]))]
            out.extend("  ".join(c.ljust(w) for c, w in zip(row, widths, strict=False)).rstrip() for row in table)
            table.clear()

    for line in lines:
        cells = UUID_TAIL.sub(r"-\1…", line).split()
        if line.startswith("GROUP ") or (table and len(cells) == len(table[0])):
            table.append(cells)
            continue
        emit()
        out.append(line)
    emit()
    return out


def step(name: str, pattern: str, nth: int = 0) -> Block:
    hits = [b for b in blocks(log(name)) if re.search(pattern, " ".join(b.command))]
    block = hits[nth]
    return Block(command=block.command, output=group_tables([x for x in block.output if "RemoteException" not in x]))


def section(block: Block, start: str, end: str | None = None, include_end: bool = False) -> list[str]:
    lines = block.output
    i = next(k for k, line in enumerate(lines) if re.search(start, line))
    if end is None:
        return lines[i:]
    j = next((k for k in range(i + 1, len(lines)) if re.search(end, lines[k])), len(lines))
    return lines[i : j + (1 if include_end else 0)]


def render(block: Block, lines: list[str] | None = None, command: bool = True, width: int = WRAP) -> str:
    view = Block(command=block.command if command else [], output=lines if lines is not None else block.output)
    return render_block(view, width=width)


def strip_ts(lines: list[str]) -> list[str]:
    return [re.sub(r"^\d{4}-\d\d-\d\dT(\d\d:\d\d:\d\d)\.\d{3} \[pid (\d+)\] ", r"\1 [\2] ", line) for line in lines]


def file_lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8-sig").splitlines()


def code_between(path: Path, start: str, end: str) -> str:
    src = path.read_text(encoding="utf-8").splitlines()
    i = next(k for k, line in enumerate(src) if start in line)
    j = next(k for k in range(i + 1, len(src)) if end in src[k])
    body = src[i:j]
    indent = min(len(x) - len(x.lstrip()) for x in body if x.strip())
    return "\n".join(x[indent:] for x in body).rstrip() + "\n"


def build_snippets() -> None:
    dv = step("02_kafka", r"docker version")
    up = step("02_kafka", r"docker compose up")
    ps = step("02_kafka", r"docker ps")
    ov = step("03_models", r"Ollama --version")
    ol = step("03_models", r"Ollama list")
    cpu = step("03_models", r"Win32_Processor")
    write_snippet(SNIP / "env.txt", "\n".join(render(b) for b in (dv, up, ps, ov, ol, cpu)))

    write_snippet(SNIP / "batch.txt", render(step("01_batch", r"hhstream\.batch")))

    reset = step("02_kafka", r"consumer-groups.sh --list")
    create = step("02_kafka", r"--create --topic")
    desc = step("02_kafka", r"--describe --topic")
    conf = step("02_kafka", r"kafka-configs.sh")
    write_snippet(SNIP / "topics.txt", "\n".join(render(b, width=WIDE) for b in (reset, create, desc, conf)))
    write_snippet(SNIP / "schemacheck.txt", render(step("02_kafka", r"schemacheck"), width=WIDE))

    pilot = step("03_models", r"hhstream\.models")
    write_snippet(SNIP / "pilot.txt", render(pilot, width=WIDE))

    lt = step("04_longtest", r"hhstream\.longtest")
    write_snippet(
        SNIP / "lt_table.txt",
        render(lt, section(lt, r"^\[longtest\] per vacancy", r"^\[longtest\] summary"), width=WIDE),
    )
    write_snippet(
        SNIP / "lt_summary.txt",
        render(lt, section(lt, r"^\[longtest\] summary", r"^\[longtest\] vacancies where"), command=False, width=WIDE),
    )
    write_snippet(
        SNIP / "lt_disputes.txt",
        render(lt, section(lt, r"^\[longtest\] vacancies where", r"^\[longtest\] details"), command=False, width=WIDE),
    )

    s05 = "05_stream"
    start = step(s05, r"Start-Svc \"sink\"")
    prod = step(s05, r"hhstream\.producer")
    write_snippet(
        SNIP / "stream_start.txt", render(start, width=WIDE) + "\n" + render(prod, strip_ts(prod.output), width=WIDE)
    )
    kill = step(s05, r"Stop-Process -Id \$victim")
    after_kill = step(s05, r"Describe-Groups", 0)
    after_pause = step(s05, r"Describe-Groups", 1)
    write_snippet(
        SNIP / "kill.txt",
        render(kill, strip_ts(kill.output), width=WIDE) + "\n" + render(after_kill, width=WIDE),
    )
    write_snippet(SNIP / "pause.txt", render(after_pause, width=WIDE))
    restart = step(s05, r"Start-Svc \"decision2\"")
    assigned = step(s05, r"assigned\|ready\|processed in this run\" \|", 0)
    write_snippet(
        SNIP / "restart.txt",
        render(restart, width=WIDE) + "\n" + render(assigned, strip_ts(assigned.output), width=WIDE),
    )
    final_groups = step(s05, r"Describe-Groups", 2)
    around = step(s05, r"offset \+7")
    write_snippet(SNIP / "final_groups.txt", render(final_groups, width=WIDE))
    write_snippet(SNIP / "around_restart.txt", render(around, strip_ts(around.output), width=WIDE))
    metrics = step(s05, r"hhstream\.metrics")
    write_snippet(
        SNIP / "metrics.txt",
        render(metrics, section(metrics, r"^\[metrics\] decision", r"^\[metrics\] lag samples"), width=WIDE),
    )
    write_snippet(
        SNIP / "metrics_lag.txt",
        render(metrics, section(metrics, r"^\[metrics\] lag samples"), command=False, width=WIDE),
    )
    sink_tail = step(s05, r"sink exit code")
    write_snippet(SNIP / "sink_end.txt", render(sink_tail, strip_ts(sink_tail.output), width=WIDE))
    errs = step(s05, r"stderr of")
    write_snippet(SNIP / "stderr.txt", render(errs, width=WIDE))

    sink_log = strip_ts(file_lines(LOGS / "sink.txt"))
    write_snippet(SNIP / "sink_log.txt", render(Block(output=sink_log[:5] + ["..."] + sink_log[-4:]), width=WIDE))

    ver = step("06_verify", r"hhstream\.verify")
    write_snippet(
        SNIP / "verify_topics.txt", render(ver, section(ver, r"^\[verify\] batch", r"^\[verify\] iceberg"), width=WIDE)
    )
    write_snippet(
        SNIP / "verify_table.txt",
        render(ver, section(ver, r"^\[verify\] iceberg", r"grade vs reference"), command=False, width=WIDE),
    )
    write_snippet(
        SNIP / "verify_quality.txt",
        render(ver, section(ver, r"grade vs reference", r"exported results"), command=False, width=WIDE),
    )
    write_snippet(SNIP / "verify_export.txt", render(ver, section(ver, r"exported results"), command=False, width=WIDE))
    offsets = step("06_verify", r"kafka-get-offsets")
    groups = step("06_verify", r"consumer-groups.sh --describe")
    write_snippet(SNIP / "verify_offsets.txt", render(groups, width=WIDE) + "\n" + render(offsets, width=WIDE))
    write_snippet(SNIP / "catalog.txt", render(step("06_verify", r"inspect_catalog"), width=WIDE))

    (SNIP / "service_code.txt").write_text(
        code_between(
            ROOT / "src/hhstream/service.py", "msg = consumer.poll(1.0)", "seconds = time.perf_counter() - t0"
        ),
        encoding="utf-8",
    )
    (SNIP / "sink_code.txt").write_text(
        code_between(ROOT / "src/hhstream/sink.py", "    def flush(self", "        offsets = f"),
        encoding="utf-8",
    )
    (SNIP / "merge_code.txt").write_text(
        code_between(ROOT / "src/hhstream/decider.py", "def merge_format(", "class Decider"), encoding="utf-8"
    )


def grab(name: str, pattern: str, group: int = 1) -> str:
    text = log(name).read_text(encoding="utf-8-sig")
    m = re.search(pattern, text, flags=re.M)
    if not m:
        raise ValueError(f"{pattern!r} not found in {name}")
    return m.group(group)


def tex_num(x: str | float, digits: int = 0) -> str:
    v = float(str(x).replace(",", ".").replace("\u00a0", "").replace(" ", ""))
    s = f"{v:,.{digits}f}".replace(",", "\\,").replace(".", "{,}")
    return s


def values() -> dict[str, str]:
    v: dict[str, str] = {}
    b = "01_batch"
    v["silverRows"] = tex_num(grab(b, r"silver rows=(\d+)"))
    v["uniqueDesc"] = tex_num(grab(b, r"unique descriptions=(\d+)"))
    v["droppedRepeats"] = tex_num(grab(b, r"dropped (\d+) repeats"))
    v["batchSize"] = grab(b, r"taken (\d+):")
    v["batchFrom"] = grab(b, r"published (\S+) \.\.")
    v["batchTo"] = grab(b, r"published \S+ \.\. (\S+),")
    v["lenMin"] = tex_num(grab(b, r"min=(\d+), median"))
    v["lenMedian"] = tex_num(grab(b, r"median=(\d+), max"))
    v["lenMax"] = tex_num(grab(b, r"median=\d+, max=(\d+)"))
    v["lenOver"] = grab(b, r"longer than 1500: (\d+)")

    k = "02_kafka"
    v["dockerVersion"] = grab(k, r"^client \S+, server (\S+)$")
    v["ollamaVersion"] = grab("03_models", r"ollama version is (\S+)")

    m = "03_models"
    v["pilotN"] = grab(m, r"pilot: (\d+) vacancies")
    for key, model in (("laya", r"laya:\S+"), ("kev", r"kev:\S+"), ("dthree", r"d3:2b")):
        row = re.search(
            rf"^\s+{model}\s+([\d.]+)\s+(\d+)/\d+\s+(\d+)/\d+$", log(m).read_text(encoding="utf-8-sig"), re.M
        )
        assert row is not None, key
        v[f"{key}Sec"] = tex_num(row.group(1), 1)
        v[f"{key}Grade"] = row.group(2)
        v[f"{key}Format"] = row.group(3)
    v["dthreeLoad"] = tex_num(grab(m, r"d3:2b: first call \(load\) ([\d.]+) s"), 1)

    lt = "04_longtest"
    v["ltMin"] = tex_num(grab(lt, r"batch vacancies: (\d+)\.\."))
    v["ltMax"] = tex_num(grab(lt, r"batch vacancies: \d+\.\.(\d+) chars"))
    rows = [json.loads(x) for x in (ROOT / "results/longtest.jsonl").read_text(encoding="utf-8").splitlines()]
    v["ltWholeSec"] = tex_num(grab(lt, r"whole\s+: .*time ([\d.]+) s"), 0)
    for key, name in (("Big", "chunks1500"), ("Small", "chunks800")):
        v[f"lt{key}Sec"] = tex_num(grab(lt, rf"{name}: answers .*time ([\d.]+) s"), 0)
        v[f"lt{key}Ratio"] = tex_num(grab(lt, rf"{name}: answers .*\(x([\d.]+) of whole\)"), 2)
        v[f"lt{key}Changed"] = grab(lt, rf"{name}: answers .*changed vs whole (\d+)/")
        v[f"lt{key}Parts"] = tex_num(grab(lt, rf"{name}: answers .*mean parts ([\d.]+)"), 1)
        v[f"lt{key}Agree"] = grab(lt, rf"{name}: answers .*agrees with keywords (\d+)/")
    v["ltWholeAgree"] = grab(lt, r"whole\s+: .*agrees with keywords (\d+)/")
    tokens = re.findall(r"^\s+\d{6,}\s+(\d+)\s+(\d+)\s", log(lt).read_text(encoding="utf-8-sig"), re.M)
    v["ltMaxTokens"] = tex_num(max(int(t) for _, t in tokens))
    v["ltRows"] = str(len(rows))

    s = "05_stream"
    v["chunkChars"] = grab(s, r"chunk_chars (\d+)")
    v["stopAt"] = grab(s, r"answers so far: (\d+);")
    v["killTime"] = grab(s, r"^(\d\d:\d\d:\d\d)\.\d+ answers so far")
    v["pauseSec"] = grab(s, r"ждём (\d+) с")
    v["committedAtRestart"] = grab(s, r"\[pid \d+\] \[decision\] assigned .*committed offset: (\d+)\s*$")
    v["runOneSpeed"] = tex_num(grab(s, r"run 1 .* ([\d.]+) vacancies/min"), 2)
    v["runTwoSpeed"] = tex_num(grab(s, r"run 2 .* ([\d.]+) vacancies/min"), 2)
    v["restartGap"] = grab(s, r"gap between answers (\d+) s")
    v["lastOffsetRunOne"] = grab(s, r"last offset of previous run (\d+)")
    v["firstOffsetRunTwo"] = grab(s, r"first offset of next run (\d+)")
    v["secMean"] = tex_num(grab(s, r"seconds per vacancy: mean ([\d.]+)"), 1)
    v["secMedian"] = tex_num(grab(s, r"seconds per vacancy: .*median ([\d.]+)"), 1)
    v["secMax"] = tex_num(grab(s, r"seconds per vacancy: .*max ([\d.]+)"), 1)
    v["speedUp"] = tex_num(grab(s, r"while the service was up: .* = ([\d.]+) vacancies/min"), 2)
    v["upMin"] = tex_num(grab(s, r"while the service was up: \d+ / ([\d.]+) min"), 1)
    v["speedWall"] = tex_num(grab(s, r"= ([\d.]+) vacancies/min including"), 2)
    v["wallMin"] = tex_num(grab(s, r"to last answer: ([\d.]+) min"), 1)
    v["lagMax"] = grab(s, r"hw7-decision: max lag (\d+)")
    v["lagMean"] = tex_num(grab(s, r"hw7-decision: max lag \d+, mean lag ([\d.]+)"), 1)
    v["lagIdle"] = grab(s, r"samples with no active consumer (\d+)")
    v["sinkLagMax"] = grab(s, r"hw7-sink: max lag (\d+)")
    v["icebergLagMax"] = grab(s, r"minus rows in iceberg: max (\d+)")
    v["lagSamples"] = grab(s, r"lag samples \(kafka-consumer-groups.sh\): (\d+)")
    v["waitMax"] = tex_num(grab(s, r"before the model took the vacancy: .*max (\d+) s"))
    v["waitMedian"] = tex_num(grab(s, r"before the model took the vacancy: .*median (\d+) s"))

    vf = "06_verify"
    v["tableRows"] = grab(vf, r"iceberg stream\.vacancy_answers: rows=(\d+)")
    v["tableUnique"] = grab(vf, r"unique vacancy_id=(\d+)")
    v["dupes"] = grab(vf, r"duplicates by vacancy_id: (\d+)")
    v["missing"] = grab(vf, r"sent but not in iceberg: (\d+)")
    v["answersMsgs"] = grab(vf, r"topic answers: (\d+) messages")
    v["answersRepeated"] = grab(vf, r"ids answered more than once: (\d+)")
    v["snapshots"] = grab(vf, r"snapshots: (\d+),")
    v["dataFiles"] = grab(vf, r"data files: (\d+)")
    v["agreeGrade"] = grab(vf, r"agreement: grade (\d+)/")
    v["agreeFormat"] = grab(vf, r"agreement: grade \d+/\d+, format (\d+)/")
    runs = log("run_all").read_text(encoding="utf-8-sig")
    v["streamMin"] = str(
        round(float(grab("run_all", r"05_stream\.ps1\s+([\d\s\u00a0]+) s").replace("\u00a0", "").replace(" ", "")) / 60)
    )
    del runs
    return v


def main() -> None:
    build_snippets()
    vals = values()
    text = "\n".join(f"\\newcommand{{\\{k}}}{{{val}}}" for k, val in sorted(vals.items()))
    (SNIP / "values.tex").write_text(text + "\n", encoding="utf-8")
    for k, val in sorted(vals.items()):
        print(f"{k} = {val}")


if __name__ == "__main__":
    main()
