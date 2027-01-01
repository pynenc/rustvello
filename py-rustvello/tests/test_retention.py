"""Retention: a worker purges finished invocations older than ``auto_final_invocation_purge_hours``."""

import json
import threading
import time

import pytest

from rustvello import App
from rustvello.rustvello import InvocationNotFoundError

from ._wait import wait_until


def test_worker_purges_a_finished_run_after_the_retention() -> None:
    app = App(app_id="retention_purge")
    app.config.auto_final_invocation_purge_hours = 1.1 / 3600  # one second: only whole seconds count
    # Run the maintenance slot (where the purge runs) about every half second.
    app.config.with_atomic_services(check_interval_minutes=0.005)

    ran = threading.Event()
    finished: list[float] = []

    @app.task
    def add(x: int, y: int) -> int:
        finished.append(time.monotonic())
        ran.set()
        return x + y

    invocation_id = str(add.submit(x=1, y=2).id)
    assert app._backend_objects is not None
    state = app._backend_objects["state_backend"]
    control = app._backend_objects["orchestrator"]
    assert json.loads(state.get_invocation(invocation_id))

    def purged() -> bool:
        try:
            control.get_invocation_status(invocation_id)
        except InvocationNotFoundError:
            return True
        return False

    app.run(num_workers=1, block=False, idle_sleep_ms=5)
    try:
        assert ran.wait(60)
        # The control record is the last one that a purge removes.
        wait_until("the purge of the finished run", purged)
        assert time.monotonic() - finished[0] > 0.9, "not before the retention"
        with pytest.raises(InvocationNotFoundError):
            state.get_invocation(invocation_id)
        assert state.list_history(invocation_id) == ([], None)
        assert state.get_result(invocation_id) is None
    finally:
        app.stop()
