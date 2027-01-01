"""Workflow coverage for the standalone Python binding layer."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta

import pytest

from rustvello import App, TaskConfig, WorkflowRoot, current_step, get_current_workflow_info, workflow_root
from rustvello.app import TaskHandle
from rustvello.rustvello import RustvelloError


def test_task_config_exposes_workflow_flag() -> None:
    cfg = TaskConfig(is_workflow_task=True)

    assert cfg.is_workflow_task is True
    assert "is_workflow_task=true" in repr(cfg)


def test_workflow_root_requires_workflow_context() -> None:
    with pytest.raises(RustvelloError, match="workflow"):
        workflow_root()


def test_workflow_decorator_marks_task_as_workflow() -> None:
    app = App(app_id="test_workflow_decorator", dev_mode_force_sync=True)

    @app.workflow
    def root(value: str) -> str:
        return value

    assert isinstance(root, TaskHandle)
    key = f"{root._language}::{root._module}.{root._name}"
    assert root.is_workflow_task is True
    assert app._task_configs[key]["is_workflow_task"] is True
    assert app._task_configs[key]["blocking"] is True


def test_regular_task_is_not_workflow() -> None:
    app = App(app_id="test_regular_task_config", dev_mode_force_sync=True)

    @app.task
    def ordinary(value: str) -> str:
        return value

    key = f"{ordinary._language}::{ordinary._module}.{ordinary._name}"
    assert ordinary.is_workflow_task is False
    assert app._task_configs[key]["is_workflow_task"] is False


def test_workflow_runs_in_synchronous_dev_mode() -> None:
    app = App(app_id="inline_workflow", dev_mode_force_sync=True)
    keys: list[str] = []

    def charge(amount: int) -> tuple[int, str]:
        keys.append(current_step().key)
        if len(keys) == 1:
            raise ValueError("card refused")
        return amount, "paid"

    @app.task
    def ship(order_id: str) -> str:
        with pytest.raises(RustvelloError, match="workflow"):
            workflow_root()  # it belongs to the workflow's own body
        return f"{order_id} shipped"

    @app.workflow
    def child(order_id: str) -> str:
        return workflow_root().step("name", lambda: current_step().key)

    @app.workflow
    def order(order_id: str) -> list[object]:
        root = workflow_root()
        with pytest.raises(ValueError):
            root.step("charge", charge, 5)
        paid = root.step("charge", charge, 5)
        root.sleep("a while", timedelta(days=30))
        shipped = root.submit_step("ship", ship, order_id).result()
        other = root.step("child", lambda: child(order_id).result())
        datetime.fromisoformat(root.utc_now())
        assert 0.0 <= root.random() < 1.0
        assert root.uuid() != root.uuid()
        return [paid, shipped, other]

    run = order("a")
    paid, shipped, other = run.result()
    assert paid == [5, "paid"]
    assert shipped == "a shipped"
    assert keys == [f"{run.id}:step:1"] * 2
    assert other.endswith(":step:1") and not other.startswith(str(run.id))
    keys.clear()
    with app.mock(ship, returns="mocked"):
        assert order("a").result()[1] == "mocked"
    with pytest.raises(RustvelloError):
        workflow_root()


@pytest.mark.parametrize("inside_a_loop", [False, True])
def test_async_workflow_runs_in_synchronous_dev_mode(inside_a_loop: bool) -> None:
    app = App(app_id="inline_async_workflow", dev_mode_force_sync=True)

    async def double(value: int) -> int:
        return value * 2

    @app.workflow
    async def flow() -> list[int]:
        root = workflow_root()
        await root.sleep_async("nap", 3600)
        steps = [root.step_async(f"double-{value}", double, value) for value in (1, 2)]
        return list(await asyncio.gather(*steps))

    async def caller() -> list[int]:
        return flow().result()

    assert (asyncio.run(caller()) if inside_a_loop else flow().result()) == [2, 4]


def test_a_signal_in_synchronous_dev_mode_says_what_to_do() -> None:
    app = App(app_id="inline_signal", dev_mode_force_sync=True)

    @app.workflow
    def approval() -> object:
        return workflow_root().wait_signal("approved", timeout=1)

    with pytest.raises(RustvelloError, match=r"wait_signal\('approved'\) needs a worker.*app\.mock\(\)"):
        approval()


def test_sqlite_workflow_execution_records_run_and_root_ops(tmp_path) -> None:
    app = App(
        app_id="test_sqlite_workflow_execution",
        backend="sqlite",
        db_path=str(tmp_path / "workflow.db"),
    )

    @app.workflow
    def root(label: str) -> dict[str, object]:
        root_ops = workflow_root()
        assert isinstance(root_ops, WorkflowRoot)
        info = get_current_workflow_info()
        return {
            "label": label,
            "workflow": info,
            "random": root_ops.random(),
            "timestamp": root_ops.utc_now(),
            "uuid": root_ops.uuid(),
        }

    invocation = root("order-123")
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)

    assert runner.run_one() is True
    result = invocation.result(timeout=5)

    assert result["label"] == "order-123"
    assert 0.0 <= result["random"] < 1.0
    datetime.fromisoformat(result["timestamp"])
    assert len(result["uuid"]) == 36
    workflow_id, workflow_type, parent_id = result["workflow"]
    assert workflow_id == str(invocation.id)
    assert workflow_type == f"python::{root._module}.{root._name}"
    assert parent_id is None

    state_backend = app._backend_objects["state_backend"]
    runs, _ = state_backend.list_workflow_runs(root._module, root._name)
    assert [json.loads(run)["workflow_id"] for run in runs] == [str(invocation.id)]
    members, _ = state_backend.list_workflow_invocations(str(invocation.id))
    assert [json.loads(member)["invocation_id"] for member in members] == [str(invocation.id)]
