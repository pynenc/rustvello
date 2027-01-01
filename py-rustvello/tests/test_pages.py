"""Lists of a store come in pages: each line once, in order, and a place to go on from."""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from rustvello import App

Page = tuple[list[Any], str | None]


@pytest.fixture(params=["memory", "sqlite"])
def app(request: pytest.FixtureRequest, tmp_path: Path) -> App:
    if request.param == "memory":
        return App(app_id="pages")
    return App(app_id="pages", backend="sqlite", db_path=str(tmp_path / "pages.db"))


def store(app: App, name: str) -> Any:
    assert app._backend_objects is not None
    return app._backend_objects[name]


def all_lines(ask: Callable[..., Page], limit: int = 2) -> list[Any]:
    """Every line of a list, read in pages of ``limit``."""
    lines: list[Any] = []
    after = None
    while True:
        page, after = ask(limit=limit, after=after)
        lines += page
        if after is None:
            return lines
        assert len(page) == limit, "only the last page is shorter"


def submit(app: App, runs: int) -> tuple[Any, list[str]]:
    @app.task
    def double(n: int) -> int:
        return 2 * n

    return double, [str(double(n).id) for n in range(runs)]


def test_runs_of_a_task(app: App) -> None:
    task, ids = submit(app, 5)
    control = store(app, "orchestrator")
    task_name = {"task_module": task._module, "task_name": task._name}
    for which in ({}, task_name, {"statuses": ["REGISTERED"]}, {**task_name, "statuses": ["REGISTERED", "FAILED"]}):
        runs = all_lines(partial(control.list_runs, **which))
        assert [run["invocation_id"] for run in runs] == ids[::-1], "the last submitted first"
    assert {run["status"] for run in runs} == {"REGISTERED"}
    assert control.list_runs(statuses=["FAILED"]) == ([], None)

    [run], _ = control.list_runs(call_id=runs[0]["call_id"])
    assert run == runs[0]

    assert control.count_runs(**task_name) == (5, True)
    assert control.count_runs(most=3) == (3, False), "it stops there"


def test_a_page_has_a_limit_of_its_own(app: App) -> None:
    submit(app, 3)
    control = store(app, "orchestrator")
    assert len(control.list_runs(limit=0)[0]) == 1
    assert len(control.list_runs(limit=1_000_000)[0]) == 3


def test_wrong_places_and_times(app: App) -> None:
    control = store(app, "orchestrator")
    with pytest.raises(ValueError, match="start again at its first page"):
        control.list_runs(after="7")
    with pytest.raises(ValueError, match="no number of seconds"):
        control.stale_runs("PENDING", -1)
    with pytest.raises(ValueError, match="seconds since 1970"):
        store(app, "state_backend").history_page(float("nan"), 0)


def test_what_a_run_did(app: App) -> None:
    _, [run] = submit(app, 1)
    assert app._build_runner(num_workers=1, idle_sleep_ms=1).run_one()
    state = store(app, "state_backend")

    def statuses(lines: list[str]) -> list[str]:
        return [json.loads(line)["status_record"]["status"] for line in lines]

    history = statuses(all_lines(partial(state.list_history, run)))
    assert (history[0], history[-1]) == ("Registered", "Success")
    assert statuses(all_lines(partial(state.list_history, run, newest_first=True))) == history[::-1]
    now = time.time()
    assert statuses(all_lines(partial(state.history_page, now - 60, now + 60))) == history

    entries, _ = state.list_history(run)
    [worker] = {json.loads(entry)["runner_id"] for entry in entries if '"Running"' in entry}
    assert statuses(all_lines(partial(state.list_attempts, worker))) == ["Running"]
    assert state.count_attempts(worker) == (1, True)


def test_runs_of_a_workflow(app: App) -> None:
    @app.task
    def child(n: int) -> int:
        return n

    @app.workflow
    def root() -> list[str]:
        return [str(child(n).id) for n in range(3)]

    run = root()
    assert app._build_runner(num_workers=1, idle_sleep_ms=1).run_one()
    children, workflow_id = run.result(timeout=5), str(run.id)
    state = store(app, "state_backend")

    def ids(lines: list[str]) -> list[str]:
        return [json.loads(line)["invocation_id"] for line in lines]

    assert ids(all_lines(partial(state.list_child_invocations, workflow_id))) == children[::-1]
    assert ids(all_lines(partial(state.list_workflow_invocations, workflow_id))) == [*children[::-1], workflow_id]
    assert all_lines(state.workflow_types) == [f"python::{root._module}.{root._name}"]
    [identity] = all_lines(partial(state.list_workflow_runs, root._module, root._name))
    assert json.loads(identity)["workflow_id"] == workflow_id


def test_workers(app: App) -> None:
    control, state = store(app, "orchestrator"), store(app, "state_backend")
    slots = ["w%1", "w%2", "w%3"]
    for name in slots:
        control.register_heartbeat(name)
        state.store_runner_context(name, "Slot", 1, "host-1", 1, parent_runner_id="w")
    state.store_runner_context("wide", "Runner", 1, "host-1", 1)
    control.register_heartbeat("w", can_run_atomic_service=True)

    def names(lines: list[str]) -> list[str]:
        return [json.loads(line)["runner_id"] for line in lines]

    assert names(all_lines(state.list_runner_contexts)) == [*slots, "wide"]
    assert names(all_lines(partial(state.list_runner_contexts, parent="w"))) == slots
    assert names(all_lines(partial(state.list_runner_contexts, id_prefix="w%"))) == slots, "% is a plain letter"
    alive = all_lines(partial(control.list_active_runners, 60))
    assert [runner["runner_id"] for runner in alive] == ["w", *slots]
    [whole], _ = control.list_active_runners(60, can_run_atomic_service=True)
    assert whole["runner_id"] == "w"

    for turn in range(3):
        control.record_atomic_service_execution("w", 1_800_000_000.5 + turn, 1_800_000_000.75 + turn)
    turns = all_lines(partial(control.service_turns, runner_id="w"))
    assert [turn["start_time"] for turn in turns] == [1_800_000_002.5, 1_800_000_001.5, 1_800_000_000.5]
    assert control.service_turns(runner_id="w%1") == ([], None)


def test_runs_without_news(app: App) -> None:
    _, ids = submit(app, 3)
    control = store(app, "orchestrator")
    for run in ids:
        control.set_invocation_status(run, "PENDING", "gone")
    assert all_lines(partial(control.stale_runs, "PENDING", 0)) == ids, "those longest in it first"
    assert control.stale_runs("PENDING", 3600) == ([], None)


def test_waiters(app: App) -> None:
    _, [run, *waiting] = submit(app, 4)
    control = store(app, "orchestrator")
    assert not control.has_waiters(run)
    for waiter in waiting:
        control.set_waiting_for(waiter, run)
    assert control.has_waiters(run)
    assert all_lines(partial(control.list_waiters, run)) == sorted(waiting)
    control.clear_waiters(run)
    assert control.list_waiters(run) == ([], None)


def test_what_satisfied_a_condition(app: App) -> None:
    triggers = store(app, "trigger")
    condition = triggers.register_status_condition("mod", "func", ["SUCCESS"])
    valid = []
    for n in range(3):
        run = f"550e8400-e29b-41d4-a716-44665544000{n}"
        valid += triggers.report_status_change(run, "mod", "func", "SUCCESS")
    assert len(valid) == 3
    assert triggers.satisfied_conditions() == ([condition], None)
    lines = all_lines(partial(triggers.valid_conditions, condition))
    assert [json.loads(line)["valid_condition_id"] for line in lines] == sorted(valid)
