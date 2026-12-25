"""rate_limit: at most N starts per period over all workers; the other runs wait in the queue."""

from __future__ import annotations

import importlib
import subprocess
import sys
import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from rustvello import App, ConfigurationError, TaskConfig, TaskHandle

from .test_telemetry_shutdown import Receiver, receiver  # noqa: F401 - a fixture

LIMIT_SECONDS = 30.0

# A file, because the worker processes import it too.
RATED_APP = """
from pathlib import Path
from rustvello import App

app = App(
    app_id="rated",
    backend="sqlite",
    db_path=str(Path(__file__).with_name("rated.db")),
    import_path="rated_app:app",
)

@app.task(rate_limit="1/d", rate_limit_by="keys", key_arguments=["customer"])
def call(customer: str, n: int) -> list:
    return [customer, n]
"""


@pytest.fixture
def rated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """The module above, freshly imported."""
    (tmp_path / "rated_app.py").write_text(RATED_APP)
    monkeypatch.syspath_prepend(str(tmp_path))
    module: Any = importlib.import_module("rated_app")
    try:
        yield module
    finally:
        module.app.stop()
        sys.modules.pop("rated_app", None)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "rate.db"


@pytest.fixture
def app(db_path: Path) -> App:
    return App(app_id="rate-limit", backend="sqlite", db_path=str(db_path))


LET_A_DAY_PASS = """
import sqlite3, sys
day = 24 * 60 * 60 * 1_000_000
connection = sqlite3.connect(sys.argv[1], timeout=10)
with connection:
    connection.execute("UPDATE rate_limits SET next_at = next_at - ?", (day,))
    connection.execute("UPDATE broker_queue SET rate_since = rate_since - ? WHERE rate_key IS NOT NULL", (day,))
    # One millisecond more: these times are rounded up.
    connection.execute(
        "UPDATE broker_reservations SET expires_at_ms = expires_at_ms - ? "
        "WHERE queue_id IN (SELECT id FROM broker_queue WHERE rate_key IS NOT NULL)",
        (day // 1000 + 1,),
    )
connection.close()
"""


def let_a_day_pass(db_path: Path) -> None:
    """Move every stored time of the rate limits into the past, instead of waiting.

    From another process: Python's ``sqlite3`` is a second copy of SQLite, and two
    copies in one process undo each other's file locks, so writes can be lost.
    """
    [real_path] = db_path.parent.glob(f"{db_path.stem}_*.db")  # the app's name is in the file name
    subprocess.run([sys.executable, "-c", LET_A_DAY_PASS, str(real_path)], check=True, timeout=30)


def limited(app: App, **options: Any) -> TaskHandle:
    """A task with these options, registered in ``app``."""

    @app.task(**options)
    def work(customer: str = "acme", n: int = 0) -> int:
        return n

    assert isinstance(work, TaskHandle)
    return work


# --- Workers -------------------------------------------------------------


@pytest.mark.parametrize("workers", ["num_workers", "num_processes"])
def test_each_key_has_its_own_line(rated: Any, workers: str) -> None:
    runs = {customer: [rated.call(customer, n) for n in range(3)] for customer in ("acme", "globex")}
    started = datetime.now(UTC)
    rated.app.run(block=False, idle_sleep_ms=10, **{workers: 2})

    def line(customer: str) -> dict[str, Any]:
        [view] = [view for view in rated.app.rate_limits() if customer in view["label"]]
        return view

    for customer, (first, _, _) in runs.items():
        assert first.result(timeout=LIMIT_SECONDS) == [customer, 0]
        view = line(customer)
        assert (view["waiting"], view["remaining"]) == (2, 0)
        assert datetime.fromisoformat(view["next_start"]) > started + timedelta(hours=23), "nothing starts today"

    let_a_day_pass(Path(rated.__file__).with_name("rated.db"))
    for customer, (_, second, third) in runs.items():
        assert second.result(timeout=LIMIT_SECONDS) == [customer, 1], "the oldest goes first"
        assert line(customer)["waiting"] == 1
        assert str(third.status) == "REGISTERED"
        assert third.cancel()
        assert (line(customer)["waiting"], line(customer)["next_start"]) == (0, None)


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
def test_a_burst_starts_at_once_and_the_rest_waits(backend: str, db_path: Path) -> None:
    app = App(app_id="rate-burst", backend=backend, db_path=str(db_path))
    work = limited(app, rate_limit="1/d", rate_limit_burst=2)
    runs = [work(n=n) for n in range(3)]
    runner = app._build_runner(num_workers=1)
    assert [runner.run_one() for _ in range(3)] == [True, True, False]
    assert [str(run.status) for run in runs] == ["SUCCESS", "SUCCESS", "REGISTERED"]


def test_a_workflow_can_have_a_limit(app: App) -> None:
    @app.workflow(rate_limit="1/d")
    def order(n: int) -> int:
        return n

    runs = [order(n) for n in range(2)]
    runner = app._build_runner(num_workers=1)
    assert [runner.run_one() for _ in range(2)] == [True, False]
    assert [str(run.status) for run in runs] == ["SUCCESS", "REGISTERED"]


def test_waits_are_exported(receiver: Receiver, db_path: Path) -> None:  # noqa: F811
    app = App(
        app_id="rate-telemetry",
        backend="sqlite",
        db_path=str(db_path),
        otlp_endpoint=receiver.endpoint,
        otlp_bearer_token="local-fixture",
    )
    work = limited(app, rate_limit="1/d")
    work(n=0)
    work(n=1)
    runner = app._build_runner(num_workers=1)
    try:
        assert runner.run_one()
        let_a_day_pass(db_path)
        assert runner.run_one()
    finally:
        runner.shutdown()
        app.stop()
    exported = b"".join(receiver.bodies)
    assert b"rustvello.rate_limit.delayed_starts" in exported
    assert b"rustvello.rate_limit.wait.duration" in exported


# --- app.rate_limits() ---------------------------------------------------


def test_rate_limits_lists_the_longest_lines_first(app: App) -> None:
    work = limited(app, rate_limit="90/m", rate_limit_by="keys", key_arguments=["customer"])
    assert app.rate_limits() == []
    for customer, count in {"one": 1, "three": 3, "two": 2}.items():
        for n in range(count):
            work(customer, n)

    views = app.rate_limits()
    assert [view["waiting"] for view in views] == [3, 2, 1]
    assert all(name in view["label"] for name, view in zip(("three", "two", "one"), views, strict=True))
    longest = views[0]
    assert longest["task_id"] == f"python::{work._module}.{work._name}"
    assert [longest[name] for name in ("limit", "quota", "window", "burst")] == ["90/m", 90, 60, 1]
    assert datetime.fromisoformat(longest["next_start"]) < datetime.fromisoformat(longest["last_start"])

    assert [view["waiting"] for view in app.rate_limits(limit=2)] == [3, 2]
    assert [view["waiting"] for view in app.rate_limits(limit=2, offset=2)] == [1]
    for task in (work, f"{work._module}.{work._name}", longest["task_id"]):
        assert len(app.rate_limits(task)) == 3
    assert app.rate_limits("shop.other") == []


# --- Options -------------------------------------------------------------


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"rate_limit": "10/x"}, 'expected "<whole number>/<s, m, h or d>", for example "10/m"'),
        ({"rate_limit": ""}, "invalid rate_limit"),
        ({"rate_limit": 1.5}, 'invalid rate_limit "1.5"'),
        ({"rate_limit": "10"}, 'for 10 starts per second write "10/s"'),
        ({"rate_limit": 10}, 'for 10 starts per second write "10/s"'),
        ({"rate_limit": "0/m"}, "at least 1 start per period is needed"),
        ({"rate_limit": "1001/s"}, "at most 1000 starts per second are possible"),
        ({"rate_limit": "10/m", "rate_limit_burst": 0}, "invalid rate_limit_burst 0; expected 1 to 1000"),
        ({"rate_limit": "10/m", "rate_limit_burst": -1}, "invalid rate_limit_burst -1; expected 1 to 1000"),
        ({"rate_limit": "10/m", "rate_limit_burst": 1001}, "invalid rate_limit_burst 1001; expected 1 to 1000"),
        ({"rate_limit": "10/m", "rate_limit_by": "customer"}, "expected task or keys"),
        ({"rate_limit": "10/m", "rate_limit_by": "keys"}, 'rate_limit_by="keys" needs key_arguments'),
        (
            {"rate_limit": "10/m", "rate_limit_by": "keys", "key_arguments": ["buyer"]},
            "`buyer` does not match any function parameter",
        ),
        (
            {"rate_limit": "10/m", "rate_limit_by": "keys", "key_arguments": ["customer"], "concurrency": "task"},
            'does not work with concurrency="task"',
        ),
    ],
)
def test_bad_values_are_refused(options: dict[str, Any], message: str) -> None:
    app = App(app_id="rate-options")
    with pytest.raises(ValueError) as refused:  # noqa: PT011 - the message is checked below
        limited(app, **options)
    assert message in str(refused.value)
    assert app.tasks == {}


def test_the_task_config_shows_the_limit() -> None:
    config = TaskConfig()
    assert (config.rate_limit, config.rate_limit_by, config.rate_limit_burst) == (None, "task", None)
    config = config.with_rate_limit(
        rate_limit=" 10/m ", rate_limit_by="keys", rate_limit_burst=3, key_arguments=["customer"]
    )
    assert (config.rate_limit, config.rate_limit_by, config.rate_limit_burst) == ("10/m", "keys", 3)


def test_the_environment_removes_a_limit(app: App, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RUSTVELLO__TASK__WORK__RATE_LIMIT", "")
    work = limited(app, rate_limit="1/d")
    for n in range(3):
        work(n=n)
    runner = app._build_runner(num_workers=1)
    assert [runner.run_one() for _ in range(4)] == [True, True, True, False]
    assert app.rate_limits() == []


def test_a_worker_does_not_start_with_a_bad_value_in_the_environment(app: App, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RUSTVELLO__TASK__WORK__RATE_LIMIT", "0/m")
    limited(app)
    give_up = threading.Timer(LIMIT_SECONDS, app.stop)  # or a worker that does start would run forever
    give_up.start()
    try:
        with pytest.raises(ConfigurationError, match="at least 1 start per period"):
            app.run(num_workers=1)
    finally:
        give_up.cancel()


def test_synchronous_dev_mode_has_no_limit() -> None:
    app = App(app_id="rate-dev", dev_mode_force_sync=True)
    work = limited(app, rate_limit="1/d")
    assert [work(n=n).result() for n in range(3)] == [0, 1, 2]
    assert app.rate_limits() == []
