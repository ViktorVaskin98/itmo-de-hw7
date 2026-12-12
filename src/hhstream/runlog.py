import json
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any


class RunLog:
    def __init__(self, path: Path | None, events: Path | None = None) -> None:
        self.path = path
        self.events = events
        for p in (path, events):
            if p is not None:
                p.parent.mkdir(parents=True, exist_ok=True)

    def __call__(self, text: str) -> None:
        line = f"{datetime.now().isoformat(timespec='milliseconds')} [pid {os.getpid()}] {text}"
        print(line, flush=True)
        if self.path is not None:
            with self.path.open("a", encoding="utf-8") as f:
                f.write(line + "\n")

    def event(self, **fields: Any) -> None:
        if self.events is None:
            return
        record = {"ts": datetime.now().isoformat(timespec="milliseconds"), "pid": os.getpid(), **fields}
        with self.events.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")


def write_pid(path: Path | None) -> None:
    if path is not None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(os.getpid()), encoding="ascii")


def stdout_utf8() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
