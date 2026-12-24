"""The running invocation is known in the other threads of a task body."""

from __future__ import annotations

import asyncio
import contextvars
import json
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from rustvello import App, Invocation, workflow_root
from rustvello.rustvello import InvocationId, RustvelloError, get_current_invocation_id


@pytest.fixture
def app(tmp_path: Path) -> App:
    return App(app_id="threads", backend="sqlite", db_path=str(tmp_path / "threads.db"))


def run(app: App, invocation: Invocation) -> Any:
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + 60
    while not invocation.status.is_terminal():
        assert time.monotonic() < deadline, f"still {invocation.status}"
        if not runner.run_one():
            time.sleep(0.01)
    return invocation.result(timeout=5)


def stored(app: App, invocation_id: InvocationId | str) -> dict[str, Any]:
    assert app._backend_objects is not None
    invocation: dict[str, Any] = json.loads(app._backend_objects["state_backend"].get_invocation(str(invocation_id)))
    return invocation


def in_copied_context(function: Callable[[], Any]) -> Any:
    """What a synchronous body does to hand its context to a thread of its own."""
    result: list[Any] = []
    context = contextvars.copy_context()
    thread = threading.Thread(target=lambda: result.append(context.run(function)))
    thread.start()
    thread.join()
    return result[0]


def test_children_started_in_a_thread_belong_to_the_workflow(app: App) -> None:
    @app.task
    def child(n: int) -> int:
        return n

    def start() -> list[str]:
        assert threading.current_thread() is not body_thread[0]
        one = child(1)
        many = child.submit_many([{"n": 2}, {"n": 3}])
        return [str(invocation.id) for invocation in [one, *many]]

    body_thread: list[threading.Thread] = []

    @app.workflow
    async def through_asyncio() -> list[str]:
        body_thread[:] = [threading.current_thread()]
        return await asyncio.to_thread(start)

    @app.workflow
    def through_a_copy() -> list[str]:
        body_thread[:] = [threading.current_thread()]
        return in_copied_context(start)

    for workflow in (through_asyncio, through_a_copy):
        invocation = workflow()
        children = run(app, invocation)
        parent = stored(app, invocation.id)
        assert len(children) == 3
        for child_id in children:
            record = stored(app, child_id)
            assert record["parent_invocation_id"] == str(invocation.id)
            assert record["workflow"]["workflow_id"] == parent["workflow"]["workflow_id"]


def test_current_invocation_in_a_thread(app: App) -> None:
    def look() -> list[Any]:
        current = app.current_invocation()
        assert current is not None
        return [current.invocation_id, current.arguments, current.num_retries]

    @app.task(max_retries=1)
    async def ask(word: str) -> list[Any]:
        seen = await asyncio.to_thread(look)
        if seen[2] == 0:
            raise RuntimeError("first attempt")
        return seen

    invocation = ask("hello")
    assert run(app, invocation) == [str(invocation.id), {"word": "hello"}, 1]


def test_steps_and_sleeps_in_a_thread(app: App) -> None:
    calls: list[str] = []

    def rest() -> str:
        root = workflow_root()
        root.step("before", calls.append, "before")
        root.sleep("nap", 0.2)
        root.step("after", calls.append, "after")
        return "rested"

    @app.workflow(max_retries=0)
    async def nap() -> str:
        return await asyncio.to_thread(rest)

    assert run(app, nap()) == "rested"
    assert calls == ["before", "after"]


def test_no_steps_inside_steps_in_a_thread(app: App) -> None:
    @app.workflow
    async def nested() -> str:
        root = workflow_root()

        async def step() -> None:
            await asyncio.to_thread(lambda: workflow_root().uuid())

        with pytest.raises(RustvelloError, match="outer"):
            await root.step_async("outer", step)
        return "refused"

    assert run(app, nested()) == "refused"


def test_a_group_started_in_a_thread(app: App) -> None:
    @app.task
    def child(n: int) -> int:
        return n

    @app.task
    def total(results: list[int]) -> int:
        return sum(results)

    @app.workflow
    async def fan_out() -> str:
        joined = await asyncio.to_thread(lambda: app.group([child(1), child(2)]).then(total))
        return str(joined.invocation_id)

    callback_id = run(app, fan_out())
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    while runner.run_one():  # the members, then the callback, which is stored only now
        pass
    assert Invocation(app, InvocationId.from_string(callback_id)).result(timeout=5) == 3


def test_nothing_is_left_after_the_attempt(app: App) -> None:
    """Neither the worker's thread nor a thread that only borrowed the context keeps the invocation."""
    after_the_work: list[str | None] = []

    @app.task
    def look() -> bool:
        context = contextvars.copy_context()

        def borrow() -> None:
            assert context.run(get_current_invocation_id) is not None
            after_the_work.append(get_current_invocation_id())

        thread = threading.Thread(target=borrow)
        thread.start()
        thread.join()
        return True

    @app.task
    def outside() -> int:
        return 1

    assert run(app, look())
    assert after_the_work == [None]
    assert get_current_invocation_id() is None
    assert stored(app, outside().id)["parent_invocation_id"] is None


def test_two_workers_do_not_mix_their_invocations(app: App) -> None:
    both_running = threading.Barrier(2, timeout=30)

    @app.task
    async def look() -> str | None:
        def in_thread() -> str | None:
            both_running.wait()
            return get_current_invocation_id()

        return await asyncio.to_thread(in_thread)

    invocations = [look(), look()]
    app.run(num_workers=2, block=False)
    try:
        assert [i.result(timeout=30) for i in invocations] == [str(i.id) for i in invocations]
    finally:
        app.stop()
