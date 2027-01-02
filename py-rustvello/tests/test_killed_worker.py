"""A worker is killed (SIGKILL) while it has runs; another worker carries each of them on correctly."""

from __future__ import annotations

import importlib
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from rustvello import Invocation

from ._wait import wait_until

KILLED_APP = """
import os
import time
from pathlib import Path

from rustvello import App, AppConfig, current_step, workflow_root

FOLDER = Path(__file__).parent
VICTIM = os.environ.get("RUSTVELLO_TEST_VICTIM") == "1"

# Only the replacement looks for dead workers often: a victim on a slow machine must not take over its own runs.
QUICK = dict(heartbeat_interval_seconds=1, runner_dead_after_seconds=2, recovery_check_interval_seconds=1)
config = AppConfig(app_id="killed", **({} if VICTIM else QUICK))
app = App(app_id="killed", backend="sqlite", db_path=str(FOLDER / "killed.db"), config=config)


def note(line):
    with open(FOLDER / "notes.log", "a") as log:
        log.write(line + "\\n")


def stay_until_killed():
    while VICTIM:
        time.sleep(0.05)


def effect(what):
    note(f"step {what} {current_step().key}")
    if what == "notify":
        stay_until_killed()


@app.workflow
def order():
    root = workflow_root()
    root.step("charge", effect, "charge")
    root.step("notify", effect, "notify")
    return "done"


@app.workflow
def trial(kind):
    root = workflow_root()
    root.step("before", note, f"{kind} before")
    value = root.sleep("nap", 3) if kind == "sleep" else root.wait_signal("go")
    if VICTIM:  # the sleep ended before the test killed this worker
        note(f"{kind} woke")
        stay_until_killed()
    root.step("after", note, f"{kind} after")
    return value


@app.task(max_recoveries=0)
def charge_once():
    note("once ran")
    stay_until_killed()
"""


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL")
def test_each_run_of_a_killed_worker_is_carried_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """One kill, four runs: inside a step, in a sleep, waiting for a signal, and one that may run only once."""
    (tmp_path / "killed_app.py").write_text(KILLED_APP)
    monkeypatch.syspath_prepend(str(tmp_path))
    killed_app: Any = importlib.import_module("killed_app")
    app = killed_app.app
    runs: dict[str, Invocation] = {
        "step": killed_app.order(),
        "sleep": killed_app.trial("sleep"),
        "signal": killed_app.trial("signal"),
        "once": killed_app.charge_once(),
    }

    def notes(kind: str) -> list[str]:
        """What the runs of this kind wrote, in order."""
        log = tmp_path / "notes.log"
        lines = [line.split(maxsplit=1) for line in log.read_text().splitlines()] if log.exists() else []
        return [what for name, what in lines if name == kind]

    path = os.pathsep.join([str(tmp_path), os.environ.get("PYTHONPATH", "")])
    victim = subprocess.Popen(
        [sys.executable, "-c", "import killed_app; killed_app.app.run(num_workers=4)"],
        env={**os.environ, "PYTHONPATH": path, "RUSTVELLO_TEST_VICTIM": "1"},
    )

    def all_in_place() -> bool:
        assert victim.poll() is None, "the worker ended before it was killed"
        waiting = all("woke" in notes(kind) or str(runs[kind].status) == "RETRY" for kind in ("sleep", "signal"))
        return waiting and len(notes("step")) == 2 and notes("once") == ["ran"]

    try:
        wait_until("all four runs at the place where the worker is killed", all_in_place)
        victim.kill()
        assert victim.wait(timeout=60) == -signal.SIGKILL
        assert {kind: str(runs[kind].status) for kind in ("step", "once")} == {"step": "RUNNING", "once": "RUNNING"}

        assert runs["signal"].send_signal("go", "now")
        app.run(num_workers=4, block=False, idle_sleep_ms=10)
        deadline = time.monotonic() + 60

        def outcome(invocation: Invocation) -> Any:
            try:
                return invocation.result(timeout=max(0.0, deadline - time.monotonic()))
            except Exception as error:
                text = f"{type(error).__name__}: {error}"
                return "not run again" if re.search("RecoveryLimitExceeded.*at most once", text) else text

        # One comparison, so that a failure shows which of the four broke and what the others did.
        ends = {kind: outcome(invocation) for kind, invocation in runs.items()}
        key = f"{runs['step'].id}:step"
        assert {kind: (end, [what for what in notes(kind) if what != "woke"]) for kind, end in ends.items()} == {
            # The saved step ran once; the interrupted one ran again with the same key.
            "step": ("done", [f"charge {key}:1", f"notify {key}:2", f"notify {key}:2"]),
            "sleep": (None, ["before", "after"]),
            "signal": ("now", ["before", "after"]),
            # max_recoveries=0: failed, and the body ran exactly once.
            "once": ("not run again", ["ran"]),
        }
    finally:
        victim.kill()
        victim.wait()
        app.stop()
        sys.modules.pop("killed_app", None)
