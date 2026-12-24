"""A parent that waits for its child with ``.result()`` changes nothing for the other tasks."""

from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from rustvello import App


@pytest.fixture(params=["sqlite", "memory"])
def app(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[App]:
    path = {"db_path": str(tmp_path / "waiting.db")} if request.param == "sqlite" else {}
    app = App(app_id="waiting", backend=request.param, **path)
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
        return flaky(n).result(timeout=30)

    app.run(num_workers=8, block=False)
    for start in range(0, 12, 3):  # five idle workers beside three waiting parents
        parents = [parent(n) for n in range(start, start + 3)]
        assert [p.result(timeout=30) for p in parents] == [start, start + 1, start + 2]
    assert len(waited) == 12
    assert min(waited.values()) >= delay - 0.01, waited


def test_other_tasks_run_while_a_child_is_running(app: App) -> None:
    running: list[bool] = []
    release: list[bool] = []

    @app.task
    def slow() -> int:
        running.append(True)
        deadline = time.monotonic() + 20
        while not release and time.monotonic() < deadline:
            time.sleep(0.01)
        return len(release)

    @app.task
    def parent() -> int:
        return slow().result(timeout=30)

    @app.task
    def other(n: int) -> int:
        return n

    app.run(num_workers=4, block=False)
    waiting = parent()
    while not running:
        time.sleep(0.01)
    time.sleep(0.2)  # the parent waits by now
    try:
        assert [other(n).result(timeout=10) for n in range(5)] == [0, 1, 2, 3, 4]
    finally:
        release.append(True)
    assert waiting.result(timeout=30) == 1
