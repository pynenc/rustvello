"""Workflows behave the same in worker processes as in worker threads."""

from __future__ import annotations

import importlib
import json
import sys
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from rustvello import Invocation
from rustvello.worker import PROTOCOL_VERSION, execute_request

LIMIT_SECONDS = 60.0
WORKERS = ["num_workers", "num_processes"]

# A file, because the worker processes import it too. Bodies leave what they did in
# files beside it, since they may run in another process.
FLOWS_APP = """
import json, os, signal
from pathlib import Path
from rustvello import (
    App, SignalTimeout, current_step, get_current_num_retries, get_current_workflow_info, workflow_root,
)

app = App(
    app_id="flows",
    backend=os.environ["RUSTVELLO_TEST_FLOWS_BACKEND"],
    db_path=str(Path(__file__).with_name("flows.db")),
    import_path="flows_app:app",
)

def note(name, value):
    with open(Path(__file__).with_name(name), "a") as file:
        file.write(json.dumps(value) + "\\n")

def effect(what):
    note("effects", [what, current_step().key])
    return what

def fail_first():
    if get_current_num_retries() == 0:
        raise RuntimeError("first attempt")

@app.workflow(max_retries=1)
def retried():
    root = workflow_root()
    paid = root.step("charge", effect, "charge")
    note("values", [root.uuid(), root.random(), root.utc_now()])
    fail_first()
    return [paid, get_current_num_retries()]

@app.workflow
def waits():
    root = workflow_root()
    root.step("before", effect, "before")
    root.sleep("nap", 0.3)
    note("asks", "go")
    answer = root.wait_signal("go")
    try:
        root.wait_signal("never", timeout=0.2)
    except SignalTimeout:
        root.step("after", effect, "after")
    return [answer, get_current_num_retries()]

@app.workflow
async def waits_async():
    root = workflow_root()
    await root.step_async("before", effect, "before")
    await root.sleep_async("nap", 0.3)
    note("asks", "go")
    answer = await root.wait_signal_async("go")
    try:
        await root.wait_signal_async("never", timeout=0.2)
    except SignalTimeout:
        await root.step_async("after", effect, "after")
    return [answer, get_current_num_retries()]

@app.workflow
def hides_the_wait():
    try:
        workflow_root().sleep("nap", 0.3)
    except BaseException:
        return "hidden"
    return "slept"

@app.task
def ship(order):
    note("shipped", order)
    return [order, get_current_workflow_info()[0]]

@app.task
def double(n):
    return 2 * n

@app.task
def add_up(numbers):
    return sum(numbers)

@app.workflow(max_retries=1)
def sends_children():
    child = workflow_root().submit_step("ship", ship, "A1")
    note("children", str(child.id))
    fail_first()
    total = app.when_all([double(1), double(2)]).then(add_up).then(double)
    return [child.result(timeout=30), total.result(timeout=30)]

def dies_once(what):
    effect(what)
    if get_current_num_retries() == 0:
        os.kill(os.getpid(), signal.SIGKILL)

@app.workflow(max_retries=1)
def killed():
    root = workflow_root()
    root.step("charge", effect, "charge")
    root.step("notify", dies_once, "notify")
    return get_current_num_retries()

@app.workflow(max_retries=1)
def fails_then_steps():
    root = workflow_root()
    fail_first()
    root.step("charge", effect, "charge")
    root.sleep("nap", 3600)

@app.workflow
def asks_for_the_root():
    return workflow_root().uuid()
"""


@pytest.fixture
def load(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[str], Any]]:
    """Imports the module above, with the given backend."""
    (tmp_path / "flows_app.py").write_text(FLOWS_APP)
    monkeypatch.syspath_prepend(str(tmp_path))
    loaded: list[Any] = []

    def load_flows(backend: str) -> Any:
        monkeypatch.setenv("RUSTVELLO_TEST_FLOWS_BACKEND", backend)
        monkeypatch.delitem(sys.modules, "flows_app", raising=False)
        loaded.append(importlib.import_module("flows_app"))
        return loaded[-1]

    try:
        yield load_flows
    finally:
        for module in loaded:
            module.app.stop()
        sys.modules.pop("flows_app", None)


@pytest.fixture
def flows(load: Callable[[str], Any]) -> Any:
    return load("sqlite")


def start(flows: Any, workers: str) -> None:
    flows.app.run(block=False, idle_sleep_ms=10, **{workers: 2})


def notes(tmp_path: Path, name: str) -> list[Any]:
    file = tmp_path / name
    return [json.loads(line) for line in file.read_text().splitlines()] if file.exists() else []


def wait_until(what: str, done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + LIMIT_SECONDS
    while not done():
        assert time.monotonic() < deadline, f"never seen: {what}"
        time.sleep(0.01)


@pytest.mark.parametrize("workers", WORKERS)
def test_a_retry_does_not_run_a_saved_step_again(flows: Any, tmp_path: Path, workers: str) -> None:
    start(flows, workers)
    invocation = flows.retried()
    assert invocation.result(timeout=LIMIT_SECONDS) == ["charge", 1]
    assert notes(tmp_path, "effects") == [["charge", f"{invocation.id}:step:1"]]
    first, second = notes(tmp_path, "values")
    assert first == second, "uuid(), random() and utc_now() give the recorded values"


@pytest.mark.parametrize("workers", WORKERS)
@pytest.mark.parametrize("flow", ["waits", "waits_async"])
def test_sleep_and_signals(flows: Any, tmp_path: Path, workers: str, flow: str) -> None:
    start(flows, workers)
    invocation: Invocation = getattr(flows, flow)()
    wait_until("the end of the sleep", lambda: bool(notes(tmp_path, "asks")))
    wait_until("the wait for the signal", lambda: str(invocation.status) == "RETRY")
    assert invocation.send_signal("go", {"by": "ana"})
    # max_retries is 0: no wait used up a retry.
    assert invocation.result(timeout=LIMIT_SECONDS) == [{"by": "ana"}, 0]
    key = f"{invocation.id}:step:"
    # The places between them belong to the sleep and the two signals.
    assert notes(tmp_path, "effects") == [["before", f"{key}1"], ["after", f"{key}5"]]


@pytest.mark.parametrize("workers", WORKERS)
def test_a_body_that_hides_the_wait_still_waits(flows: Any, workers: str) -> None:
    start(flows, workers)
    assert flows.hides_the_wait().result(timeout=LIMIT_SECONDS) == "slept"


@pytest.mark.parametrize("workers", WORKERS)
def test_child_tasks(flows: Any, tmp_path: Path, workers: str) -> None:
    start(flows, workers)
    invocation = flows.sends_children()
    # The child is a member of the workflow; the joined runs give (2 + 4) * 2.
    assert invocation.result(timeout=LIMIT_SECONDS) == [["A1", str(invocation.id)], 12]
    first, second = notes(tmp_path, "children")
    assert first == second, "the second attempt found the child of the first"
    assert notes(tmp_path, "shipped") == ["A1"]


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL")
def test_a_killed_process_keeps_the_finished_steps(flows: Any, tmp_path: Path) -> None:
    start(flows, "num_processes")
    invocation = flows.killed()
    assert invocation.result(timeout=LIMIT_SECONDS) == 1
    charge, notify = f"{invocation.id}:step:1", f"{invocation.id}:step:2"
    assert notes(tmp_path, "effects") == [["charge", charge], ["notify", notify], ["notify", notify]]


def test_memory_is_refused_in_a_process(load: Callable[[str], Any]) -> None:
    flows = load("memory")
    start(flows, "num_processes")
    with pytest.raises(RuntimeError, match="ConfigurationError.*needs a database backend.*--workers"):
        flows.asks_for_the_root().result(timeout=LIMIT_SECONDS)


def test_a_replaced_attempt_cannot_save_and_the_current_one_can(flows: Any, tmp_path: Path) -> None:
    """What the process answers to a request, for an attempt that is no longer the last one and for the last one."""
    invocation = flows.fails_then_steps()
    assert flows.app._build_runner(num_workers=1, idle_sleep_ms=1).run_one()
    workflow_id = str(invocation.id)
    state = flows.app._backend_objects["state_backend"]
    identity = json.loads(state.get_workflow_data(workflow_id, "rustvello.execution.identity.v1"))
    current = identity["execution_trace_context"]

    task = flows.fails_then_steps
    request = {
        "protocol": PROTOCOL_VERSION,
        "invocation_id": workflow_id,
        "language": "python",
        "module": task._module,
        "name": task._name,
        "args": {},
        "num_retries": 1,
        "workflow": {
            "workflow_id": workflow_id,
            "workflow_type": f"python::{task._module}.{task._name}",
            "parent_id": None,
            "depth": 0,
        },
        "is_workflow_defining": True,
    }
    replaced = execute_request(flows.app, {**request, "traceparent": f"00-{'1' * 32}-{'2' * 16}-01"})
    assert not replaced["ok"] and "can no longer save steps" in replaced["message"]
    assert notes(tmp_path, "effects") == [], "it stops before the effect"

    answer = execute_request(flows.app, {**request, **current})
    assert notes(tmp_path, "effects") == [["charge", f"{workflow_id}:step:1"]]
    suspended = answer.pop("suspended")
    assert answer == {"ok": False}
    assert (suspended["kind"], suspended["name"]) == ("sleep", "nap")
    assert datetime.fromisoformat(suspended["until"]).tzinfo is not None
