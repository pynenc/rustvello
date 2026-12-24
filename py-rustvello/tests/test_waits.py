"""Sleeps and signals: a workflow waits without a worker and goes on where it was."""

from __future__ import annotations

import asyncio
import gc
import logging
import signal
import subprocess
import sys
import textwrap
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from rustvello import (
    App,
    Invocation,
    InvocationId,
    SignalTimeout,
    WorkflowSuspended,
    current_step,
    get_current_num_retries,
    workflow_root,
)
from rustvello.rustvello import ConfigurationError, InvocationNotFoundError, RustvelloError


@pytest.fixture
def app(tmp_path: Path) -> App:
    return App(app_id="waits", backend="sqlite", db_path=str(tmp_path / "waits.db"))


def run(app: App, invocation: Invocation) -> Any:
    """Work until the invocation has ended, also while it only waits."""
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + 60
    while not invocation.status.is_terminal():
        assert time.monotonic() < deadline, f"still {invocation.status}"
        if not runner.run_one():
            time.sleep(0.01)
    return invocation.result(timeout=5)


def run_until_it_waits(app: App, invocation: Invocation) -> None:
    assert app._build_runner(num_workers=1, idle_sleep_ms=1).run_one()
    assert str(invocation.status) == "RETRY"


def test_sleep_ends_the_attempt_and_steps_are_not_repeated(app: App) -> None:
    calls: list[str] = []
    bodies: list[float] = []

    @app.workflow
    def trial(user: str) -> str:
        bodies.append(time.time())
        root = workflow_root()
        root.step("welcome", calls.append, f"welcome {user}")
        root.sleep("trial", 1)
        assert time.time() - bodies[0] >= 1, "never early"
        root.step("reminder", calls.append, f"reminder {user}")
        return "done"

    invocation = trial("ana")
    run_until_it_waits(app, invocation)
    assert calls == ["welcome ana"]
    assert run(app, invocation) == "done"
    assert calls == ["welcome ana", "reminder ana"]
    assert len(bodies) >= 2


def test_sleeps_use_up_no_retry(app: App) -> None:
    retries: list[int | None] = []

    @app.workflow(max_retries=0)
    def nap() -> str:
        retries.append(get_current_num_retries())
        root = workflow_root()
        root.sleep("one", 0.2)
        root.sleep("two", timedelta(milliseconds=200))
        root.sleep_until("three", datetime.now(UTC) + timedelta(milliseconds=200))
        return "rested"

    assert run(app, nap()) == "rested"
    assert set(retries) == {0}


def test_a_time_in_the_past_does_not_wait(app: App) -> None:
    bodies: list[int] = []

    @app.workflow
    def late() -> str:
        bodies.append(1)
        root = workflow_root()
        root.sleep("negative", timedelta(seconds=-5))
        root.sleep_until("past", datetime(2020, 1, 1, tzinfo=UTC))
        with pytest.raises(SignalTimeout):
            root.wait_signal("negative timeout", timeout=-5)
        return "done"

    assert run(app, late()) == "done"
    assert bodies == [1]


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_except_exception_does_not_catch_a_wait(app: App, caplog: pytest.LogCaptureFixture, kind: str) -> None:
    events: list[str] = []

    @app.workflow
    def careful() -> str:
        try:
            workflow_root().sleep("nap", 1)
        except Exception:  # noqa: BLE001 - the point of the test
            events.append("caught")
        finally:
            events.append("finally")
        return "done"

    @app.workflow
    async def careful_async() -> str:
        try:
            await workflow_root().sleep_async("nap", 1)
        except Exception:  # noqa: BLE001 - the point of the test
            events.append("caught")
        finally:
            events.append("finally")
        return "done"

    invocation = careful() if kind == "sync" else careful_async()
    run_until_it_waits(app, invocation)
    assert events == ["finally"]
    assert run(app, invocation) == "done"
    assert set(events) == {"finally"}
    gc.collect()  # asyncio reports an exception nobody read when the task is freed
    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING] == []


def test_a_body_that_catches_the_wait_still_waits(app: App) -> None:
    waiting: list[str] = []
    calls: list[str] = []

    @app.workflow
    def stubborn() -> str:
        root = workflow_root()
        try:
            root.sleep("nap", 1)
        except WorkflowSuspended as suspended:
            waiting.append(suspended.waiting)
            with pytest.raises(WorkflowSuspended):
                root.step("hidden", calls.append, "hidden")
            return "swallowed"
        return "slept"

    invocation = stubborn()
    run_until_it_waits(app, invocation)
    assert run(app, invocation) == "slept"
    assert (set(waiting), calls) == ({"nap"}, [])


def test_wrong_use_is_explained_and_takes_no_place(app: App) -> None:
    @app.workflow
    def misuse() -> str:
        root = workflow_root()
        naive = datetime(2030, 1, 1)
        for sleep_until in (root.sleep_until, root.sleep_until_async):
            with pytest.raises(ValueError, match="no timezone"):
                sleep_until("a", naive)
        for length in (float("nan"), float("inf"), 1e15, timedelta.max):
            for wait in (root.sleep, root.sleep_async, root.wait_signal, root.wait_signal_async):
                with pytest.raises(ValueError, match="'a' cannot wait for"):
                    wait("a", length)
        with pytest.raises(RustvelloError, match="name needs"):
            root.sleep("", 1)
        with pytest.raises(RustvelloError, match="name needs"):
            root.wait_signal("")
        return str(root.step("a", lambda: current_step().key))

    invocation = misuse()
    assert run(app, invocation) == f"{invocation.id}:step:1"


def test_waits_are_refused_inside_a_step(app: App) -> None:
    @app.workflow
    def nested() -> int:
        root = workflow_root()
        past = datetime(2020, 1, 1, tzinfo=UTC)

        def outer() -> int:
            uses: list[Callable[[], Any]] = [
                lambda: root.sleep("inner", 0),
                lambda: root.sleep_until("inner", past),
                lambda: root.sleep_async("inner", 0),
                lambda: root.sleep_until_async("inner", past),
                lambda: root.wait_signal("inner", 0),
                lambda: root.wait_signal_async("inner", 0),
            ]
            for use in uses:
                with pytest.raises(RustvelloError, match="inside step 'outer'"):
                    use()
            return len(uses)

        return int(root.step("outer", outer))

    assert run(app, nested()) == 6


def test_waits_are_refused_beside_another_step(app: App) -> None:
    @app.workflow
    async def beside() -> str:
        root = workflow_root()
        step = root.step_async("a", dict)
        with pytest.raises(ConfigurationError, match="beside another step"):
            await asyncio.gather(step, root.sleep_async("nap", 1))
        with pytest.raises(ConfigurationError, match="beside another step"):
            await asyncio.gather(step, root.wait_signal_async("go"))
        assert await step == {}

        sleep = root.sleep_async("nap", 0)
        with pytest.raises(ConfigurationError, match="beside another step"):
            await asyncio.gather(sleep, root.step_async("b", dict))
        await sleep
        return "done"

    assert run(app, beside()) == "done"


def approval(app: App, seen: list[Any]) -> Invocation:
    @app.workflow
    def publish() -> Any:
        answer = workflow_root().wait_signal("approval")
        seen.append(answer)
        return answer

    invocation: Invocation = publish()
    return invocation


def test_signal_sent_before_the_wait_is_kept(app: App) -> None:
    seen: list[Any] = []
    invocation = approval(app, seen)
    assert invocation.send_signal("approval", {"by": "ana", "notes": ("a", None, 1.5, "é")})
    answer = {"by": "ana", "notes": ["a", None, 1.5, "é"]}
    assert run(app, invocation) == answer
    assert seen == [answer], "the body ran once"


def test_signal_wakes_a_waiting_workflow(app: App, tmp_path: Path) -> None:
    seen: list[Any] = []
    invocation = approval(app, seen)
    run_until_it_waits(app, invocation)
    assert seen == []
    sender = App(app_id="waits", backend="sqlite", db_path=str(tmp_path / "waits.db"))
    assert sender.send_signal(str(invocation.id), "other", 1)
    assert sender.send_signal(str(invocation.id), "approval")
    assert run(app, invocation) is None
    assert seen == [None], "a signal without a value is not a timeout"


def test_the_first_signal_counts(app: App) -> None:
    seen: list[Any] = []
    invocation = approval(app, seen)
    assert app.send_signal(invocation, "approval", "first") is True
    assert app.send_signal(invocation.id, "approval", "second") is False
    assert run(app, invocation) == "first"
    assert app.send_signal(invocation, "approval", "third") is False
    assert app.send_signal(invocation, "too late") is False, "the workflow has ended"


def test_wrong_signals_are_refused(app: App) -> None:
    @app.task
    def plain() -> None: ...

    invocation = approval(app, [])
    with pytest.raises(InvocationNotFoundError):
        app.send_signal(InvocationId(), "approval")
    with pytest.raises(ValueError, match="invocation_id"):
        app.send_signal("not an id", "approval")
    with pytest.raises(ConfigurationError, match="not a workflow"):
        app.send_signal(plain(), "approval")
    with pytest.raises(ConfigurationError, match="name needs"):
        invocation.send_signal("")
    with pytest.raises(TypeError, match="JSON serializable"):
        invocation.send_signal("approval", object())
    assert invocation.send_signal("approval"), "nothing was stored before"


def test_a_late_signal_does_not_change_a_timeout(app: App) -> None:
    timeouts: list[str] = []

    @app.workflow
    def publish() -> list[str]:
        root = workflow_root()
        try:
            first = root.wait_signal("approval", timeout=timedelta(milliseconds=200))
        except TimeoutError as error:
            first = type(error).__name__
            timeouts.append(first)
        return [first, root.wait_signal("go")]

    invocation = publish()
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + 60
    while not timeouts:
        assert time.monotonic() < deadline
        if not runner.run_one():
            time.sleep(0.01)
    assert str(invocation.status) == "RETRY", "it waits for the second signal"
    assert invocation.send_signal("approval", "late")
    assert invocation.send_signal("go", "now")
    assert run(app, invocation) == ["SignalTimeout", "now"]


def test_async_waits(app: App) -> None:
    calls: list[str] = []
    retries: list[int | None] = []

    @app.workflow
    async def trial() -> list[Any]:
        retries.append(get_current_num_retries())
        root = workflow_root()
        await root.step_async("before", calls.append, "before")
        await root.sleep_async("one", 0.2)
        await root.sleep_until_async("two", datetime.now(UTC) + timedelta(milliseconds=200))
        with pytest.raises(SignalTimeout, match="'never'"):
            await root.wait_signal_async("never", timeout=0.2)
        answer = await root.wait_signal_async("go")
        await root.step_async("after", calls.append, "after")
        return [answer, await root.step_async("sum", lambda: 1 + 1)]

    invocation = trial()
    run_until_it_waits(app, invocation)
    assert invocation.send_signal("go", {"n": 1})
    assert run(app, invocation) == [{"n": 1}, 2]
    assert calls == ["before", "after"]
    assert set(retries) == {0}


WAITING_WORKFLOW = """
import os, signal, sys
from pathlib import Path
from rustvello import App, AppConfig, workflow_root

folder, role, kind = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
app = App(
    app_id="killed", backend="sqlite", db_path=str(folder / "killed.db"),
    config=AppConfig(
        app_id="killed", heartbeat_interval_seconds=1, runner_dead_after_seconds=2, recovery_check_interval_seconds=1
    ),
)

def effect(what):
    with open(folder / "effects.log", "a") as log:
        log.write(f"{what}\\n")

@app.workflow
def trial(kind):
    root = workflow_root()
    root.step("before", effect, "before")
    value = root.sleep("nap", 1) if kind == "sleep" else root.wait_signal("go")
    if role == "victim":
        os.kill(os.getpid(), signal.SIGKILL)  # the sleep ended before the test killed this worker
    root.step("after", effect, "after")
    return value

if __name__ == "__main__":
    print(trial(kind).id) if role == "submit" else app.run()
"""


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL")
@pytest.mark.parametrize("kind", ["sleep", "signal"])
def test_worker_killed_while_the_workflow_waits(tmp_path: Path, kind: str) -> None:
    script = tmp_path / "trial.py"
    script.write_text(textwrap.dedent(WAITING_WORKFLOW))

    def start(role: str) -> subprocess.Popen[str]:
        command = [sys.executable, str(script), str(tmp_path), role, kind]
        return subprocess.Popen(command, stdout=subprocess.PIPE, text=True)

    processes = [start("submit")]
    try:
        out, _ = processes[0].communicate(timeout=60)
        app = App(app_id="killed", backend="sqlite", db_path=str(tmp_path / "killed.db"))
        invocation = Invocation(app, InvocationId.from_string(out.strip()))

        victim = start("victim")
        processes.append(victim)
        deadline = time.monotonic() + 60
        while victim.poll() is None and str(invocation.status) != "RETRY":
            assert time.monotonic() < deadline, f"still {invocation.status}"
            time.sleep(0.01)
        victim.kill()
        assert victim.wait(timeout=60) == -signal.SIGKILL

        if kind == "signal":
            assert invocation.send_signal("go", "now")
        processes.append(start("replacement"))
        assert invocation.result(timeout=60) == ("now" if kind == "signal" else None)
    finally:
        for process in processes:
            process.kill()
            process.wait()
    assert (tmp_path / "effects.log").read_text().split() == ["before", "after"], "each step ran once"
