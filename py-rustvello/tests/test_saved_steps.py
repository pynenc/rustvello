"""Saved workflow steps: a finished step is not run again, and changed code is refused."""

from __future__ import annotations

import asyncio
import signal
import subprocess
import sys
import textwrap
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from rustvello import (
    App,
    Invocation,
    WorkflowStepMismatch,
    current_step,
    get_current_num_retries,
    workflow_root,
)
from rustvello.rustvello import RustvelloError


@pytest.fixture
def app(tmp_path: Path) -> App:
    return App(app_id="steps", backend="sqlite", db_path=str(tmp_path / "steps.db"))


def run(app: App, invocation: Invocation) -> Any:
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    while runner.run_one():
        pass
    return invocation.result(timeout=5)


def fail_first() -> None:
    if get_current_num_retries() == 0:
        raise RuntimeError("first attempt")


def test_saved_step_is_not_run_again(app: App) -> None:
    calls: list[str] = []

    def charge(order: str, amount: int = 1) -> tuple[str, int]:
        assert current_step().name == "charge"
        calls.append(current_step().key)
        return order, amount

    @app.workflow(max_retries=1)
    def place_order(order: str) -> list[Any]:
        paid = workflow_root().step("charge", charge, order, amount=3)
        assert paid == [order, 3], "as JSON gives it, on the first run too"
        # A helper that asks for the root again continues the count.
        note = workflow_root().step("note", lambda: calls.append("note"))
        fail_first()
        return [paid, note]

    invocation = place_order("A1")
    assert run(app, invocation) == [["A1", 3], None]
    assert calls == [f"{invocation.id}:step:1", "note"]


def test_failed_step_called_again_keeps_its_key(app: App) -> None:
    calls: list[str] = []

    def flaky() -> str:
        calls.append(current_step().key)
        if len(calls) < 3:
            raise ConnectionError("not yet")
        return "done"

    @app.workflow(max_retries=1)
    def retrying() -> str:
        root = workflow_root()
        while True:
            try:
                result = root.step("flaky", flaky)
                break
            except ConnectionError:
                pass
        fail_first()
        return str(result)

    invocation = retrying()
    assert run(app, invocation) == "done"
    assert calls == [f"{invocation.id}:step:1"] * 3


def test_failed_step_does_not_lend_its_key(app: App) -> None:
    calls: list[tuple[int, str]] = []

    def charge(customer: int) -> int:
        calls.append((customer, current_step().key))
        if customer == 1 and len(calls) == 1:
            raise TimeoutError("the charge may have gone through")
        return customer

    @app.workflow(max_retries=1)
    def charge_all() -> list[int]:
        root = workflow_root()
        charged = []
        for customer in (1, 2):
            try:
                charged.append(root.step("charge", charge, customer))
            except TimeoutError:
                pass
        fail_first()
        return charged

    invocation = charge_all()
    assert run(app, invocation) == [1, 2]
    first, second = f"{invocation.id}:step:1", f"{invocation.id}:step:2"
    assert calls == [(1, first), (2, second), (1, first)]


@pytest.mark.parametrize("change", ["name", "arguments"])
def test_changed_step_fails_without_a_retry(app: App, change: str) -> None:
    bodies: list[int] = []
    amounts: list[int] = []

    @app.workflow(max_retries=3)
    def changed() -> None:
        second = bool(bodies)
        bodies.append(1)
        name = "refund" if second and change == "name" else "charge"
        amount = 20 if second and change == "arguments" else 10
        workflow_root().step(name, amounts.append, amount)
        raise RuntimeError("after the step")

    with pytest.raises(RuntimeError, match='saved step "charge", now asked for'):
        run(app, changed())
    assert (len(bodies), amounts) == (2, [10])


def test_mismatch_says_what_was_saved(app: App) -> None:
    seen: list[WorkflowStepMismatch] = []

    @app.workflow(max_retries=1)
    def changed() -> None:
        try:
            workflow_root().step(f"step {get_current_num_retries()}", dict)
        except WorkflowStepMismatch as error:
            seen.append(error)
        fail_first()

    run(app, changed())
    assert (seen[0].position, seen[0].saved, seen[0].asked) == (1, 'step "step 0"', 'step "step 1"')


def test_root_is_refused_inside_a_step(app: App) -> None:
    @app.workflow
    def nested() -> list[str]:
        root = workflow_root()

        def outer() -> list[str]:
            errors = []
            uses: list[Callable[[], Any]] = [root.uuid, root.random, root.utc_now, lambda: root.step("inner", dict)]
            for use in uses:
                with pytest.raises(RustvelloError, match="inside step 'outer'") as error:
                    use()
                errors.append(str(error.value))
            return errors

        errors: list[str] = root.step("outer", outer)
        assert root.uuid()
        return errors

    assert len(run(app, nested())) == 4
    with pytest.raises(RustvelloError, match="inside a workflow step"):
        current_step()


def test_misuse_is_explained_before_anything_runs(app: App) -> None:
    @app.task
    def ship() -> None: ...

    async def later() -> None: ...

    @app.workflow
    def misuse() -> list[Any]:
        root = workflow_root()
        with pytest.raises(TypeError, match="step_async"):
            root.step("a", later)
        with pytest.raises(TypeError, match="submit_step"):
            root.step("a", ship)
        with pytest.raises(TypeError, match="needs a task"):
            root.submit_step("a", later)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="JSON serializable"):
            root.step("a", print, object())
        with pytest.raises(RustvelloError, match="signal name"):
            root.step("", dict)
        return [root.step("a", lambda: current_step().key)]

    invocation = misuse()
    assert run(app, invocation) == [f"{invocation.id}:step:1"], "no place was used up"


def test_async_steps_run_at_once_in_call_order(app: App) -> None:
    calls: list[str] = []

    async def fetch(name: str, delay: float) -> str:
        await asyncio.sleep(delay)
        calls.append(f"{name} {current_step().key[-1]}")
        return name

    @app.workflow(max_retries=1)
    async def gather() -> list[str]:
        root = workflow_root()
        found = await asyncio.gather(
            root.step_async("slow", fetch, "slow", 0.05), root.step_async("quick", fetch, "quick", 0)
        )
        found.append(await root.step_async("plain", str.upper, "sync"))
        fail_first()
        return found

    assert run(app, gather()) == ["slow", "quick", "SYNC"]
    assert calls == ["quick 2", "slow 1"]


def test_task_step_returns_the_same_child(app: App) -> None:
    shipped: list[str] = []
    children: list[str] = []

    @app.task
    def ship(order: str) -> str:
        shipped.append(order)
        return f"parcel {order}"

    @app.workflow(max_retries=1)
    def place_order(order: str) -> str:
        children.append(str(workflow_root().submit_step("ship", ship, order).id))
        fail_first()
        return children[-1]

    invocation = place_order("A1")
    child = run(app, invocation)
    assert children == [child, child]
    assert shipped == ["A1"]


KILLED_ORDER = """
import os, signal, sys
from pathlib import Path
from rustvello import App, AppConfig, current_step, workflow_root

folder, die = Path(sys.argv[1]), sys.argv[2]
app = App(
    app_id="killed", backend="sqlite", db_path=str(folder / "killed.db"),
    config=AppConfig(
        app_id="killed", heartbeat_interval_seconds=1, runner_dead_after_seconds=2, recovery_check_interval_seconds=1
    ),
)

def effect(what):
    with open(folder / "effects.log", "a") as log:
        log.write(f"{what} {current_step().key}\\n")
        log.flush()
        os.fsync(log.fileno())
    if die == what:
        os.kill(os.getpid(), signal.SIGKILL)

@app.workflow
def order():
    root = workflow_root()
    root.step("charge", effect, "charge")
    root.step("notify", effect, "notify")
    return "done"

if __name__ == "__main__":
    print(order().result(timeout=60)) if die == "submit" else app.run()
"""


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL")
def test_worker_killed_inside_a_step(tmp_path: Path) -> None:
    script = tmp_path / "order.py"
    script.write_text(textwrap.dedent(KILLED_ORDER))

    def start(die: str) -> subprocess.Popen[str]:
        command = [sys.executable, str(script), str(tmp_path), die]
        return subprocess.Popen(command, stdout=subprocess.PIPE, text=True)

    client = start("submit")
    killed = start("notify")
    replacement = None
    try:
        assert killed.wait(timeout=60) == -signal.SIGKILL
        replacement = start("nothing")
        out, _ = client.communicate(timeout=60)
        assert out.split() == ["done"]
    finally:
        for process in (client, killed, replacement):
            if process is not None:
                process.kill()
                process.wait()
    effects = [line.split() for line in (tmp_path / "effects.log").read_text().splitlines()]
    assert [what for what, _ in effects] == ["charge", "notify", "notify"], "the saved step ran once"
    assert effects[1] == effects[2], "the interrupted step ran again with the same key"
