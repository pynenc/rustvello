"""A worker older than sleeps and signals shares a queue with sleeping workflows.

Installs the old version from PyPI, so it only runs when asked:
``make test-mixed-versions``.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

OLD_VERSION = "0.15.0"
"""The last release without sleeps and signals."""
WORKFLOWS = 5
PLAIN_TASKS = 20
SLEEP = 12.0

# The same file for both versions; only the new one has the workflow.
APP = f"""
import sys, time
from pathlib import Path
from rustvello import App, Invocation, InvocationId, workflow_root

role, folder = sys.argv[1], Path(sys.argv[2])
app = App(app_id="mixed", backend="sqlite", db_path=str(folder / "mixed.db"))

def note(line):
    with open(folder / "log", "a") as log:
        log.write(line + "\\n")

@app.task
def plain(n: int) -> None:
    note(f"plain {{n}} {{role}}")

if role == "old":
    assert not hasattr(app, "send_signal"), "this is not an old version"
else:
    @app.workflow
    def trial(n: int) -> str:
        root = workflow_root()
        root.step("start", note, f"start {{n}}")
        root.sleep("nap", {SLEEP})
        root.step("end", note, f"end {{n}}")
        return "done"

def work(seconds, until=lambda: False):
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not until():
        if not runner.run_one():
            time.sleep(0.01)

if role == "submit":
    trials = [trial(n) for n in range({WORKFLOWS})]
    work(30, lambda: all(str(t.status) == "RETRY" for t in trials))
    assert all(str(t.status) == "RETRY" for t in trials)
    for n in range({PLAIN_TASKS}):
        plain(n)
    print(*(t.id for t in trials))
elif role == "old":
    work(3)
else:
    trials = [Invocation(app, InvocationId.from_string(id)) for id in sys.argv[3:]]
    work(60, lambda: all(t.status.is_terminal() for t in trials))
    print(*(t.result(timeout=1) for t in trials))
"""


@pytest.mark.skipif("RUSTVELLO_TEST_MIXED_VERSIONS" not in os.environ, reason="run make test-mixed-versions")
def test_old_worker_leaves_sleeping_workflows_alone(tmp_path: Path) -> None:
    script = tmp_path / "mixed_app.py"
    script.write_text(APP)
    old_python = str(tmp_path / "old" / "bin" / "python")
    subprocess.run(["uv", "venv", "-q", str(tmp_path / "old")], check=True)
    subprocess.run(["uv", "pip", "install", "-q", "--python", old_python, f"rustvello=={OLD_VERSION}"], check=True)

    def start(python: str, *arguments: str) -> str:
        command = [python, str(script), arguments[0], str(tmp_path), *arguments[1:]]
        done = subprocess.run(command, capture_output=True, text=True, timeout=120, check=False)
        assert done.returncode == 0, done.stderr
        return done.stdout.strip()

    def log() -> list[str]:
        return (tmp_path / "log").read_text().splitlines()

    submitted = time.monotonic()
    ids = start(sys.executable, "submit").split()
    asleep = log()
    start(old_python, "old")
    assert time.monotonic() - submitted < SLEEP, "too slow: the workflows woke up beside the old worker"

    beside = log()[len(asleep) :]
    assert sorted(beside) == sorted(f"plain {n} old" for n in range(PLAIN_TASKS)), "the old worker did work"
    assert start(sys.executable, "new", *ids).split() == ["done"] * WORKFLOWS
    points = [line for line in log() if not line.startswith("plain")]
    expected = [f"{point} {n}" for point in ("start", "end") for n in range(WORKFLOWS)]
    assert sorted(points) == sorted(expected), "each step ran once"
