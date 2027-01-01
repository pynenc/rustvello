"""Tests for the Rustvello high-level app API."""

import json
import threading

import pytest

from rustvello import (
    AppConfig,
    InvocationStatus,
    RustMemBroker,
    RustMemOrchestrator,
    RustMemStateBackend,
    RustMemTriggerStore,
    Rustvello,
    TaskConfig,
)
from rustvello.rustvello import RustTaskRunnerBuilder, TaskNotRegisteredError


class TestRustvelloApp:
    def test_create_default(self):
        app = Rustvello()
        assert repr(app) == "Rustvello(...)"

    def test_create_with_config(self):
        cfg = AppConfig(app_id="test_app", dev_mode_force_sync=True)
        app = Rustvello(config=cfg)
        assert app is not None

    def test_register_and_submit(self):
        app = Rustvello()
        app.register_task("mymod", "add", lambda args: "result")
        inv_id = app.submit("mymod", "add", {"x": "1", "y": "2"})
        assert inv_id is not None
        assert len(str(inv_id)) > 0

    def test_submit_unregistered_task_raises(self):
        app = Rustvello()
        with pytest.raises(TaskNotRegisteredError):
            app.submit("nomod", "nofunc")

    def test_get_status_after_submit(self):
        app = Rustvello()
        app.register_task("mod", "fn", lambda args: "ok")
        inv_id = app.submit("mod", "fn")
        status = app.get_status(inv_id)
        assert isinstance(status, InvocationStatus)
        assert str(status) == "REGISTERED", "nothing runs it here"

    def test_register_with_task_config(self):
        app = Rustvello()
        cfg = TaskConfig(max_retries=3)
        app.register_task("mod", "fn", lambda args: "ok", config=cfg)
        inv_id = app.submit("mod", "fn")
        status = app.get_status(inv_id)
        assert str(status) == "REGISTERED", "nothing runs it here"

    def test_get_result_after_a_runner_ran_the_task(self):
        broker, orchestrator, state_backend = RustMemBroker(), RustMemOrchestrator(), RustMemStateBackend()
        app = Rustvello.from_backends(orchestrator, state_backend, broker, RustMemTriggerStore())

        def fn(args):
            return '"hello_world"'  # a result is JSON text

        app.register_task("mod", "fn", fn)
        inv_id = app.submit("mod", "fn")
        assert app.get_result(inv_id) is None

        builder = RustTaskRunnerBuilder()
        builder.with_backends(broker, orchestrator, state_backend)
        builder.register_task("mod", "fn", fn)
        assert builder.build().run_one()
        assert str(app.get_status(inv_id)) == "SUCCESS"
        assert app.get_result(inv_id) == '"hello_world"'

    def test_dev_mode_runs_the_task_at_submit(self):
        app = Rustvello(config=AppConfig(dev_mode_force_sync=True))
        calls = []

        def fn(args):
            calls.append(args)
            return '"hello_world"'

        app.register_task("mod", "fn", fn)
        inv_id = app.submit("mod", "fn")
        assert len(calls) == 1
        assert str(app.get_status(inv_id)) == "SUCCESS"
        assert app.call_sync("mod", "fn") == '"hello_world"'

    def test_a_call_that_takes_long_holds_up_no_other_thread(self):
        app = Rustvello()
        begun, others_done = threading.Event(), threading.Event()

        def slow(args):
            begun.set()
            return json.dumps(others_done.wait(5))

        app.register_task("mod", "slow", slow)
        app.register_task("mod", "fn", lambda args: "1")
        results = []
        thread = threading.Thread(target=lambda: results.append(app.call_sync("mod", "slow")))
        thread.start()
        try:
            assert begun.wait(30)
            inv_id = app.submit("mod", "fn")
            assert str(app.get_status(inv_id)) == "REGISTERED"
            app.register_task("mod", "one_more", lambda args: "1")
            others_done.set()
        finally:
            thread.join()
        assert results == ["true"]
