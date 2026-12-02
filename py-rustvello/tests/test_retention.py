"""Retention: a worker purges finished invocations older than ``auto_final_invocation_purge_hours``."""

import json
import time

import pytest

from rustvello import App


def test_worker_purges_a_finished_run_after_the_retention() -> None:
    app = App(app_id="retention_purge")
    app.config.auto_final_invocation_purge_hours = 1 / 1200  # about 3 seconds
    # Run the maintenance slot (where the purge runs) about every half second.
    app.config.with_atomic_services(interval_minutes=0.01, check_interval_minutes=0.005)

    @app.task
    def add(x: int, y: int) -> int:
        return x + y

    app.run(num_workers=1, block=False, idle_sleep_ms=5)
    try:
        invocation = add.submit(x=1, y=2)
        assert invocation.result(timeout=10) == 3
        invocation_id = str(invocation.id)
        assert app._backend_objects is not None
        state = app._backend_objects["state_backend"]
        control = app._backend_objects["orchestrator"]
        assert json.loads(state.get_invocation(invocation_id))

        deadline = time.monotonic() + 30
        while True:
            try:
                state.get_invocation(invocation_id)
            except Exception:  # noqa: BLE001 - "not found" once purged
                break
            if time.monotonic() > deadline:
                pytest.fail("the finished invocation was not purged")
            time.sleep(0.2)

        assert json.loads(state.get_history(invocation_id)) == []
        assert state.get_result(invocation_id) is None
        try:
            control.get_invocation_status(invocation_id)
        except Exception:  # noqa: BLE001 - "not found" once purged
            pass
        else:
            pytest.fail("the control record outlived the purge")
    finally:
        app.stop()
