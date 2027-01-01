"""A parent that waits for its child with ``.result()`` changes nothing for the other tasks."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from rustvello import App, get_current_invocation_id

from ._wait import wait_until


@pytest.fixture
def app(tmp_path: Path) -> Iterator[App]:
    app = App(app_id="waiting", backend="sqlite", db_path=str(tmp_path / "waiting.db"))
    yield app
    app.stop()


def test_retry_delay_is_kept(app: App) -> None:
    delay = 0.4
    failed: dict[int, float] = {}
    waited: dict[int, float] = {}

    @app.task(retry_for=(ConnectionError,), max_retries=1, retry_delay=delay, retry_jitter="none")
    def flaky(n: int) -> int:
        if n not in failed:
            failed[n] = time.monotonic()
            raise ConnectionError("no answer")
        waited[n] = time.monotonic() - failed[n]
        return n

    @app.task
    def parent(n: int) -> int:
        return flaky(n).result(timeout=60)

    app.run(num_workers=8, block=False)  # five idle workers beside three waiting parents
    assert app.wait_results([parent(n) for n in range(3)], timeout=60) == [0, 1, 2]
    assert len(waited) == 3
    assert min(waited.values()) >= delay - 0.01, waited


def test_other_tasks_run_while_a_child_is_running(app: App) -> None:
    running: list[str | None] = []
    release = threading.Event()

    @app.task
    def slow() -> bool:
        running.append(get_current_invocation_id())
        return release.wait(60)

    @app.task
    def parent() -> bool:
        return slow().result(timeout=60)

    @app.task
    def other(n: int) -> int:
        return n

    app.run(num_workers=4, block=False)
    waiting = parent()
    try:
        wait_until("the child running", lambda: running)
        assert app._backend_objects is not None
        control = app._backend_objects["orchestrator"]
        wait_until("the parent waiting for it", lambda: control.list_waiters(running[0])[0] == [str(waiting.id)])
        assert [other(n).result(timeout=30) for n in range(5)] == [0, 1, 2, 3, 4]
        assert not waiting.status.is_terminal()
    finally:
        release.set()
    assert waiting.result(timeout=60) is True
