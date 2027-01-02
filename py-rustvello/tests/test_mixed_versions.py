"""A worker older than sleeps, signals and rate limits shares a queue with a new one.

And a worker and a Celler keeper, of which one is of the last release.

Installs the old versions from PyPI, so it only runs when asked:
``make test-mixed-versions``.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from ._wait import wait_until

pytestmark = pytest.mark.skipif(
    "RUSTVELLO_TEST_MIXED_VERSIONS" not in os.environ, reason="run make test-mixed-versions"
)

OLD_VERSION = "0.15.0"
"""The last release without sleeps and signals; it has no rate limits either."""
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

# Three runs of a task that may start once a day. The old version knows the task, not the limit.
LIMITED_APP = """
import inspect, sys, time
from pathlib import Path
from rustvello import App, AppConfig

role, folder = sys.argv[1], Path(sys.argv[2])
config = AppConfig(app_id="limited", recovery_check_interval_seconds=1)
app = App(app_id="limited", backend="sqlite", db_path=str(folder / "limited.db"), config=config)
knows_limits = "rate_limit" in inspect.signature(app.task).parameters
assert knows_limits == (role != "old"), "not the version this role needs"

@app.task(**({"rate_limit": "1/d"} if knows_limits else {}))
def limited(n: int) -> None:
    with open(folder / "log", "a") as log:
        log.write(f"limited {n} {role}\\n")

if role == "submit":
    for n in range(3):
        limited(n)
elif role == "old":
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if not runner.run_one():
            time.sleep(0.01)
else:
    app.run(num_workers=1, idle_sleep_ms=10, block=False)  # with maintenance, which run_one() has not
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and app.rate_limits()[0]["waiting"] != 1:
        time.sleep(0.05)
    app.stop()
print(*(limit["waiting"] for limit in app.rate_limits()) if knows_limits else ())
"""

# A result, one that is large enough to go as a file, a saved step, and an error.
CELLER_APP = """
import sys, time
from rustvello import App, workflow_root

app = App(app_id="mixed", backend="celler", celler_url=sys.argv[3])

@app.task
def text(length: int) -> str:
    return "x" * length

@app.task
def fails() -> None:
    raise ValueError("no such order")

@app.workflow
def order(n: int) -> int:
    return workflow_root().step("double", lambda n: 2 * n, n)

app.run(num_workers=1, idle_sleep_ms=10, block=False)
try:
    small, large, doubled, failed = text(3), text(200_000), order(21), fails()
    print(small.result(timeout=60), len(large.result(timeout=60)), doubled.result(timeout=60))
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and not failed.status.is_terminal():
        time.sleep(0.05)
    print(failed.status)
finally:
    app.stop()
"""


def _python_with(folder: Path, package: str) -> str:
    python = str(folder / "bin" / "python")
    subprocess.run(["uv", "venv", "-q", "--allow-existing", str(folder)], check=True)
    subprocess.run(["uv", "pip", "install", "-q", "--python", python, package], check=True)
    return python


@pytest.fixture(scope="module")
def old_python(tmp_path_factory: pytest.TempPathFactory) -> str:
    """An interpreter with the old version."""
    return _python_with(tmp_path_factory.mktemp("old"), f"rustvello=={OLD_VERSION}")


@pytest.fixture(scope="module")
def last_python(tmp_path_factory: pytest.TempPathFactory) -> str:
    """An interpreter with the last release, when that has Celler."""
    python = _python_with(tmp_path_factory.mktemp("last"), "rustvello")
    look = (
        "from importlib import metadata, util\n"
        "print(metadata.version('rustvello'), util.find_spec('rustvello.celler') is not None)"
    )
    done = subprocess.run([python, "-c", look], capture_output=True, text=True, timeout=60, check=True)
    version, has_celler = done.stdout.split()
    if has_celler != "True":
        pytest.skip(f"the last release, {version}, has no Celler: this begins with the first one that has it")
    return python


class Script:
    """An app for both versions, run with a role: ``submit``, ``old`` or ``new``."""

    def __init__(self, folder: Path, source: str) -> None:
        self.folder = folder
        self.file = folder / "mixed_app.py"
        self.file.write_text(source)

    def start(self, python: str, role: str, *arguments: str) -> str:
        command = [python, str(self.file), role, str(self.folder), *arguments]
        done = subprocess.run(command, capture_output=True, text=True, timeout=120, check=False)
        assert done.returncode == 0, done.stderr
        return done.stdout.strip()

    def log(self) -> list[str]:
        return (self.folder / "log").read_text().splitlines()


def test_old_worker_leaves_sleeping_workflows_alone(tmp_path: Path, old_python: str) -> None:
    script = Script(tmp_path, APP)
    start, log = script.start, script.log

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


def test_a_run_taken_by_an_old_worker_does_not_stop_the_line(tmp_path: Path, old_python: str) -> None:
    script = Script(tmp_path, LIMITED_APP)
    assert script.start(sys.executable, "submit") == "3"
    script.start(old_python, "old")
    assert script.log() == ["limited 0 old"], "it takes the called run and does not see those that wait"
    assert script.start(sys.executable, "new") == "1", "maintenance called the next run"
    assert script.log() == ["limited 0 old", "limited 1 new"], "the old worker did not count its start"


@contextmanager
def _keeper(python: str, folder: Path) -> Iterator[str]:
    """A keeper of the version that *python* has, and its address."""
    with socket.create_server(("127.0.0.1", 0)) as free:
        address = ("127.0.0.1", free.getsockname()[1])
    listen = f"{address[0]}:{address[1]}"
    config, log = folder / "keeper.toml", folder / "keeper.log"
    config.write_text(f"folder = {json.dumps(str(folder / 'store'))}\nlisten = {json.dumps(listen)}\n")
    command = [python, "-m", "rustvello.celler", "serve", "--config", str(config)]

    def answers() -> bool:
        assert keeper.poll() is None, log.read_text()
        try:
            socket.create_connection(address, timeout=1).close()
        except OSError:
            return False
        return True

    with log.open("w") as out, subprocess.Popen(command, cwd=folder, stdout=out, stderr=out) as keeper:
        try:
            wait_until("the keeper answers", answers)
            yield f"celler://{listen}"
        finally:
            keeper.terminate()


@pytest.mark.parametrize("old", ["worker", "keeper"])
def test_a_worker_and_a_keeper_of_two_versions_work_together(tmp_path: Path, last_python: str, old: str) -> None:
    pythons = {"worker": sys.executable, "keeper": sys.executable, old: last_python}
    with _keeper(pythons["keeper"], tmp_path) as url:
        told = Script(tmp_path, CELLER_APP).start(pythons["worker"], "work", url)
    assert told.splitlines() == ["xxx 200000 42", "FAILED"]
