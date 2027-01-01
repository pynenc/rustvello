"""Waiting for a result: the store tells of the end, and nothing asks it every few milliseconds."""

from __future__ import annotations

import _thread
import asyncio
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from pathlib import Path
from typing import Any

import pytest

from rustvello import App

from ._wait import CountingEngine

LONG = 30.0  # a pause nobody should ever wait for


@pytest.fixture(params=["memory", "sqlite"])
def app(request: pytest.FixtureRequest, tmp_path: Path) -> App:
    if request.param == "memory":
        return App(app_id="wait")
    return App(app_id="wait", backend="sqlite", db_path=str(tmp_path / "wait.db"))


def by_result(app: App, run: Any) -> Any:
    return run.result(timeout=60, poll_interval=LONG)


def by_result_async(app: App, run: Any) -> Any:
    return asyncio.run(run.result_async(timeout=60, poll_interval=LONG))


def by_wait_results(app: App, run: Any) -> Any:
    [result] = app.wait_results([run], timeout=60, poll_interval=LONG)
    return result


@pytest.mark.parametrize("wait", [by_result, by_result_async, by_wait_results])
def test_the_end_of_a_run_ends_the_wait(app: App, wait: Callable[[App, Any], Any]) -> None:
    @app.task
    def seven() -> int:
        return 7

    run = seven()
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    worker = threading.Timer(0.1, runner.run_one)
    started = time.monotonic()
    worker.start()
    try:
        assert wait(app, run) == 7
    finally:
        worker.join()
    assert time.monotonic() - started < LONG / 2, "it slept through the end"


def test_many_async_waits_need_no_thread_each(app: App) -> None:
    @app.task
    def double(n: int) -> int:
        return 2 * n

    runs = [double(n) for n in range(50)]
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    engine = counting(app)

    async def wait_for_all() -> list[int]:
        # For the looks. A wait that kept one of the two would keep the others out.
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=2))
        waits = [asyncio.create_task(run.result_async(timeout=60, poll_interval=LONG)) for run in runs]
        while engine.calls.get("wait_for_end", 0) < len(runs):
            assert time.monotonic() - started < LONG / 2, "not all runs are waited for at the same time"
            await asyncio.sleep(0.01)
        assert not any(wait.done() for wait in waits)
        while runner.run_one():
            pass
        return await asyncio.gather(*waits)

    started = time.monotonic()
    assert asyncio.run(wait_for_all()) == [2 * n for n in range(50)]
    assert time.monotonic() - started < LONG / 2


word: ContextVar[str] = ContextVar("word", default="")


class HeldEngine:
    """Each read of the store ends only once the event loop has shown that it goes on."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self.loop_goes_on = threading.Event()
        self.reads: list[tuple[str, bool, str]] = []

    def __getattr__(self, name: str) -> Any:
        call = getattr(self._engine, name)
        if name not in ("get_statuses", "get_result"):
            return call

        def read(*args: Any) -> Any:
            self.loop_goes_on.clear()
            self.reads.append((name, self.loop_goes_on.wait(5), word.get()))
            return call(*args)

        return read


def test_a_slow_store_does_not_stop_the_event_loop(app: App) -> None:
    @app.task
    def seven() -> int:
        return 7

    run = seven()
    assert app._build_runner(num_workers=1, idle_sleep_ms=1).run_one()
    engine = HeldEngine(app._engine)
    app._engine = engine  # type: ignore[assignment]

    async def wait_and_go_on() -> Any:
        word.set("carried")
        wait = asyncio.create_task(run.result_async(timeout=30))
        while not wait.done():
            engine.loop_goes_on.set()
            await asyncio.sleep(0.001)
        return await wait

    assert asyncio.run(wait_and_go_on()) == 7
    assert engine.reads == [("get_statuses", True, "carried"), ("get_result", True, "carried")]


def counting(app: App) -> CountingEngine:
    engine = CountingEngine(app._engine)
    app._engine = engine  # type: ignore[assignment]
    return engine


def test_a_wait_looks_rarely_and_ends_on_time(app: App) -> None:
    @app.task
    def never() -> None: ...

    run = never()
    engine = counting(app)
    started = time.monotonic()
    with pytest.raises(TimeoutError, match=f"Invocation {run.id} still REGISTERED after 0.4s"):
        run.result(timeout=0.4)
    assert 0.4 <= time.monotonic() - started < 5
    assert engine.calls["get_statuses"] <= 4, "eight with a fixed pause of 50 ms"


def test_a_step_that_has_not_started_is_asked_for_alone_only_once(app: App) -> None:
    @app.task
    def never() -> int:
        return 1

    @app.task
    def after(n: int) -> int:
        return n

    step = never().then(after)
    engine = counting(app)
    with pytest.raises(TimeoutError, match="still PENDING"):
        step.result(timeout=0.3)
    assert engine.calls["get_status"] == 1
    assert 2 <= engine.calls["get_statuses"] <= 12, "the store cannot tell when it starts"

    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    while runner.run_one():
        pass
    assert step.result(timeout=5) == 1


def test_ctrl_c_ends_a_wait(app: App) -> None:
    @app.task
    def never() -> None: ...

    run = never()
    key = threading.Timer(0.1, _thread.interrupt_main)
    started = time.monotonic()
    try:
        with pytest.raises(KeyboardInterrupt):
            key.start()
            run.result(timeout=LONG, poll_interval=LONG)
    finally:
        key.cancel()
        key.join()
    assert time.monotonic() - started < LONG / 2


def test_a_wrong_hint_cannot_make_a_loop_spin() -> None:
    engine: Any = App(app_id="wait_hint")._engine
    unknown = "550e8400-e29b-41d4-a716-446655440000"  # the memory store answers at once
    started = time.monotonic()
    end = engine.wait_for_end([unknown], 0.2, LONG)
    assert end.wait(LONG)
    assert 0.2 <= time.monotonic() - started < LONG / 2

    nothing = engine.wait_for_end([], 0.0, LONG)
    assert not nothing.wait(0.02), "without runs there is no news"
    nothing.stop()
    with pytest.raises(ValueError, match="no number of seconds"):
        engine.wait_for_end([unknown], 0.0, -1.0)
