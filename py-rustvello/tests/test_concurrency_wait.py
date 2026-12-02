"""on_concurrency_limit="wait": a refused run is parked once and woken in order."""

import threading
import time

import pytest

from rustvello import App


def _wait_until(check, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "condition not reached in time"
        time.sleep(0.01)


def test_waiting_runs_park_then_run_in_arrival_order(tmp_path) -> None:
    app = App(app_id="park-wake", backend="sqlite", db_path=str(tmp_path / "park.db"))
    release = threading.Event()
    finished: list[int] = []

    @app.task(concurrency="task", running_concurrency=1, on_concurrency_limit="wait")
    def one_at_a_time(n: int) -> int:
        if n == 0:
            assert release.wait(timeout=20), "holder never released"
        finished.append(n)
        return n

    holder = one_at_a_time(0)
    app.run(num_workers=2, idle_sleep_ms=5, block=False)
    try:
        _wait_until(lambda: str(holder.status) == "RUNNING")
        waiting = [one_at_a_time(n) for n in range(1, 5)]
        _wait_until(lambda: all(str(inv.status) == "CONCURRENCY_CONTROLLED" for inv in waiting))
        release.set()
        assert [inv.result(timeout=20) for inv in waiting] == [1, 2, 3, 4]
        assert holder.result(timeout=20) == 0
    finally:
        release.set()
        app.stop()
    assert finished == [0, 1, 2, 3, 4]


def test_skip_is_the_default_and_drops_refused_runs(tmp_path) -> None:
    app = App(app_id="park-skip", backend="sqlite", db_path=str(tmp_path / "skip.db"))
    release = threading.Event()

    @app.task(concurrency="task", running_concurrency=1)
    def single(n: int) -> int:
        if n == 0:
            assert release.wait(timeout=20), "holder never released"
        return n

    holder = single(0)
    app.run(num_workers=2, idle_sleep_ms=5, block=False)
    try:
        _wait_until(lambda: str(holder.status) == "RUNNING")
        refused = single(1)
        _wait_until(lambda: str(refused.status) == "CONCURRENCY_CONTROLLED_FINAL")
        release.set()
        assert holder.result(timeout=20) == 0
    finally:
        release.set()
        app.stop()


def test_unknown_mode_is_rejected() -> None:
    app = App(app_id="park-invalid")
    with pytest.raises(ValueError, match="on_concurrency_limit"):

        @app.task(on_concurrency_limit="bounce")
        def never(n: int) -> int:
            return n
