"""Tasks that wait for their children do not keep the children from running."""

from __future__ import annotations

import importlib
import json
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import rustvello.app as app_module
from rustvello import App, AppConfig, TaskTimeoutError
from rustvello.worker import PROTOCOL_VERSION, WaitLines, execute_request

SLOTS = 2
PARENTS = 8  # more than the slots, or nothing could jam
LIMIT_SECONDS = 20.0

WAYS = [
    "by_result",
    "by_result_async",
    "by_gather",
    "by_wait_results",
    "by_thread",
    "by_join",
    "by_join_async",
    "by_submit_step",
]


@pytest.fixture(
    scope="module", params=[("memory", "threads"), ("sqlite", "threads"), ("sqlite", "processes")], ids="-".join
)
def pool(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    """The tasks of ``_pool_app`` with a worker of two slots; its ``workers`` says which kind."""
    backend, workers = request.param
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("RUSTVELLO_TEST_POOL_BACKEND", backend)
        patch.setenv("RUSTVELLO_TEST_POOL_DB", str(tmp_path_factory.mktemp("waiting") / "pool.db"))
        patch.syspath_prepend(str(Path(__file__).parent))
        # The app reads the environment when it is imported, here and in other test files.
        patch.delitem(sys.modules, "_pool_app", raising=False)
        module: Any = importlib.import_module("_pool_app")
        module.workers = workers
        module.app.config.broker_queues = ["default", "cpu"]
        module.app.config.runner_queues = ["cpu"]
        size = {"num_processes": SLOTS} if workers == "processes" else {"num_workers": SLOTS}
        module.app.run(block=False, idle_sleep_ms=10, **size)
        try:
            yield module
        finally:
            module.app.stop()
            sys.modules.pop("_pool_app", None)


@pytest.mark.parametrize("way", WAYS)
def test_more_waiting_parents_than_slots(pool: Any, way: str) -> None:
    if way == "by_submit_step" and pool.workers == "processes":
        pytest.skip("workflow_root() needs a worker with threads")
    parents = [getattr(pool, way)(n) for n in range(PARENTS)]
    assert pool.app.wait_results(parents, timeout=LIMIT_SECONDS) == [4 * n for n in range(PARENTS)]


def test_children_that_wait_too(pool: Any) -> None:
    chains = [pool.nested(3) for _ in range(SLOTS + 1)]
    assert pool.app.wait_results(chains, timeout=LIMIT_SECONDS) == [3] * len(chains)


def test_a_task_cannot_wait_for_itself(pool: Any) -> None:
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="CycleDetectedError.*waits for its own result"):
        pool.waits_for_itself().result(timeout=LIMIT_SECONDS)
    assert time.monotonic() - started < pool.WAIT_SECONDS / 2, "an error at once, not at the timeout"


def waiting_app(app_id: str) -> App:
    """An app whose worker does not serve the queue ``nobody``."""
    config = AppConfig(app_id=app_id, broker_queues=["default", "nobody"], runner_queues=["default"])
    config.cancellation_check_interval_seconds = 0.05
    return App(app_id=app_id, config=config)


def test_a_cancelled_parent_stops_waiting() -> None:
    app = waiting_app("waiting_cancelled")
    waiting = threading.Event()
    stopped: list[str] = []

    @app.task(queue="nobody")
    def never() -> None: ...

    @app.task
    def parent() -> None:
        waiting.set()
        try:
            never().result(timeout=60)
        except Exception as error:
            stopped.append(type(error).__name__)
            raise

    app.run(num_workers=1, block=False, idle_sleep_ms=10)
    try:
        invocation = parent()
        assert waiting.wait(10)
        assert invocation.cancel()
        deadline = time.monotonic() + 10
        while not stopped and time.monotonic() < deadline:
            time.sleep(0.01)
        assert stopped == ["InvocationCancelledError"]
    finally:
        app.stop()


def test_no_slot_is_lent_when_it_is_turned_off() -> None:
    app = waiting_app("waiting_off")
    app.config.max_lent_slots = 0

    @app.task
    def child() -> int:
        return 1

    @app.task
    def parent() -> int:
        return child().result(timeout=0.5)

    app.run(num_workers=1, block=False, idle_sleep_ms=10)
    try:
        with pytest.raises(RuntimeError, match="TimeoutError"):
            parent().result(timeout=10)
    finally:
        app.stop()


def test_max_lent_slots_comes_from_every_source(monkeypatch: pytest.MonkeyPatch) -> None:
    assert AppConfig().max_lent_slots is None
    assert AppConfig(max_lent_slots=3).max_lent_slots == 3
    monkeypatch.setenv("RUSTVELLO__MAX_LENT_SLOTS", "5")
    config = AppConfig.from_env()
    assert config.max_lent_slots == 5
    config.max_lent_slots = None
    assert config.max_lent_slots is None


class CountingEngine:
    """Passes every call on to the engine and counts it by name."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self.calls: dict[str, int] = {}

    def __getattr__(self, name: str) -> Any:
        self.calls[name] = self.calls.get(name, 0) + 1
        return getattr(self._engine, name)


def test_wait_results_asks_for_all_statuses_at_once() -> None:
    app = App(app_id="waiting_statements")

    @app.task
    def double(n: int) -> int:
        return 2 * n

    invocations = [double(n) for n in range(20)]
    engine = CountingEngine(app._engine)
    app._engine = engine  # type: ignore[assignment]
    with pytest.raises(TimeoutError, match="20 invocation"):
        app.wait_results(invocations, timeout=0)
    assert engine.calls == {"get_statuses": 1}

    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    while runner.run_one():
        pass
    engine.calls.clear()
    assert app.wait_results(invocations, timeout=0) == [2 * n for n in range(20)]
    assert engine.calls == {"get_statuses": 1, "get_result": 20}, "a finished run is not waited for"


def test_wait_results_of_nothing() -> None:
    assert App(app_id="waiting_nothing").wait_results([]) == []


# --- The lines a worker process writes while its body waits ---------------------


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The time ``WaitLines`` sees, as a list of one."""
    now = [100.0]
    monkeypatch.setattr("rustvello.worker.monotonic", lambda: now[0])
    return now


def test_a_wait_and_its_end_are_written_at_once(clock: list[float]) -> None:
    lines: list[dict[str, Any]] = []
    waits = WaitLines(lambda line: lines.append(json.loads(line)))
    waits.begin(["a", "b"], None).end()
    waits.begin([], "j").end()
    assert lines == [
        {"event": "wait", "on": ["a", "b"]},
        {"event": "resume"},
        {"event": "wait", "join": "j"},
        {"event": "resume"},
    ]


def test_open_waits_share_one_line(clock: list[float]) -> None:
    lines: list[dict[str, Any]] = []
    waits = WaitLines(lambda line: lines.append(json.loads(line)))
    first = waits.begin(["a"], None)
    others = [waits.begin([name], None) for name in "bcb"]
    join = waits.begin([], "j")
    assert lines == [{"event": "wait", "on": ["a"]}], "changes are collected"

    clock[0] += 1
    first.check()
    others[0].check()
    assert lines[1:] == [{"event": "wait", "on": ["a", "b", "c"]}]

    clock[0] += 1
    first.end()
    for other in others:
        other.end()
    clock[0] += 1
    join.check()
    join.end()
    assert lines[2:] == [
        {"event": "wait", "on": ["b", "c"]},
        {"event": "wait", "join": "j"},
        {"event": "resume"},
    ]


def test_a_narrowed_wait_is_told_with_the_next_poll(clock: list[float]) -> None:
    lines: list[dict[str, Any]] = []
    waits = WaitLines(lambda line: lines.append(json.loads(line)))
    wait = waits.begin(["a", "b"], None)
    clock[0] += 1
    wait.check()
    assert len(lines) == 1, "nothing changed"
    wait.narrow(["b"])
    wait.check()
    assert lines[1:] == [{"event": "wait", "on": ["b"]}]


def test_nothing_is_written_after_the_answer() -> None:
    lines: list[str] = []
    waits = WaitLines(lines.append)
    left_behind = waits.begin(["a"], None)
    waits.close()
    left_behind.end()
    waits.begin(["b"], None)
    assert len(lines) == 1


def test_a_timeout_during_a_line_is_raised_after_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_module, "task_body_armed", lambda: True)
    lines: list[str] = []

    def interrupted_write(line: str) -> None:
        if not lines:
            app_module._deliver_deadline_signal(0, None)  # as SIGALRM in the middle of the write
        lines.append(line)

    waits = WaitLines(interrupted_write)
    with pytest.raises(TaskTimeoutError):
        waits.begin(["a"], None)
    assert [json.loads(line)["event"] for line in lines] == ["wait", "resume"]


def test_a_request_writes_its_waits_before_the_answer() -> None:
    app = App(app_id="waiting_lines")

    @app.task
    def child() -> int:
        return 1

    never_run = child()

    @app.task
    def parent() -> int:
        return never_run.result(timeout=0.1, poll_interval=0.01)

    request = {
        "protocol": PROTOCOL_VERSION,
        "invocation_id": "00000000-0000-4000-8000-000000000001",
        "language": "python",
        "module": parent._module,
        "name": parent._name,
        "args": {},
    }
    lines: list[dict[str, Any]] = []
    answer = execute_request(app, request, lambda line: lines.append(json.loads(line)))
    assert not answer["ok"] and answer["error_type"] == "TimeoutError"
    assert lines == [{"event": "wait", "on": [str(never_run.id)]}, {"event": "resume"}]
