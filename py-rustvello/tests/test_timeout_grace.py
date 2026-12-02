"""``timeout`` raises inside the body first; ``timeout_grace`` later the attempt is abandoned.

Covers worker threads (``PyThreadState_SetAsyncExc``), coroutines (cancellation
reported as ``TaskTimeoutError``) and worker processes (``SIGALRM``).
"""

import asyncio
import importlib
import os
import signal
import sys
import time
from pathlib import Path

import pytest

import rustvello
from rustvello import App, SoftTimeLimitExceeded, TaskTimeoutError

sys.path.insert(0, str(Path(__file__).parent))


def _run_one(app: App) -> float:
    """Run one invocation on a single worker thread; return the wall time it took."""
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    started = time.monotonic()
    assert runner.run_one()
    return time.monotonic() - started


def test_exception_is_exported_with_its_celery_alias() -> None:
    assert rustvello.TaskTimeoutError is TaskTimeoutError
    assert SoftTimeLimitExceeded is TaskTimeoutError
    assert issubclass(TaskTimeoutError, rustvello.rustvello.TaskError)


# --- Worker threads ----------------------------------------------------------


def test_thread_body_in_a_python_loop_gets_the_exception_and_runs_finally() -> None:
    app = App(app_id="grace_thread_finally")
    events: list[str] = []

    @app.task(timeout=0.1, timeout_grace=2.0)
    def spins() -> str:
        try:
            while True:
                pass
        finally:
            events.append("finally")

    invocation = spins()
    elapsed = _run_one(app)
    assert elapsed < 1.5, f"the body did not stop at its deadline ({elapsed:.2f}s)"
    assert events == ["finally"]
    with pytest.raises(RuntimeError, match="TaskTimeoutError"):
        invocation.result(timeout=1)


def test_thread_body_that_catches_the_exception_and_returns_succeeds() -> None:
    app = App(app_id="grace_thread_returns")

    @app.task(timeout=0.1, timeout_grace=2.0)
    def spins() -> str:
        try:
            while True:
                pass
        except SoftTimeLimitExceeded:
            return "cleaned up"

    invocation = spins()
    assert _run_one(app) < 1.5
    assert invocation.result(timeout=1) == "cleaned up"
    assert str(invocation.status) == "SUCCESS"


def test_thread_body_that_raises_another_error_fails_with_it() -> None:
    app = App(app_id="grace_thread_other_error")

    @app.task(timeout=0.1, timeout_grace=2.0, max_retries=2, retry_for=(KeyError,))
    def spins() -> str:
        try:
            while True:
                pass
        except TaskTimeoutError as error:
            raise ValueError("cleanup failed") from error

    invocation = spins()
    _run_one(app)
    with pytest.raises(RuntimeError, match="ValueError"):
        invocation.result(timeout=1)


def test_thread_body_that_finishes_before_the_deadline_is_untouched() -> None:
    app = App(app_id="grace_thread_fast")

    @app.task(timeout=5.0, timeout_grace=0.1)
    def quick() -> int:
        total = 0
        for value in range(1000):
            total += value
        return total

    invocation = quick()
    _run_one(app)
    assert invocation.result(timeout=1) == sum(range(1000))
    time.sleep(0.1)  # nothing pending may surface in this thread afterwards
    assert sum(range(10)) == 45


# --- Coroutines ----------------------------------------------------------------


def test_async_body_runs_finally_and_fails_with_task_timeout_error() -> None:
    app = App(app_id="grace_async_finally")
    events: list[str] = []

    @app.task(timeout=0.1, timeout_grace=2.0)
    async def naps() -> str:
        try:
            await asyncio.sleep(30)
        finally:
            events.append("finally")
        return "never"

    invocation = naps()
    assert _run_one(app) < 1.5
    assert events == ["finally"]
    with pytest.raises(RuntimeError, match="TaskTimeoutError"):
        invocation.result(timeout=1)


def test_async_body_that_catches_the_cancellation_and_returns_succeeds() -> None:
    app = App(app_id="grace_async_returns")

    @app.task(timeout=0.1, timeout_grace=2.0)
    async def naps() -> str:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            return "cleaned up"
        return "never"

    invocation = naps()
    assert _run_one(app) < 1.5
    assert invocation.result(timeout=1) == "cleaned up"


# --- Worker processes ------------------------------------------------------------

needs_sigalrm = pytest.mark.skipif(not hasattr(signal, "setitimer"), reason="worker deadlines use SIGALRM")


@pytest.fixture(scope="module")
def pool(tmp_path_factory: pytest.TempPathFactory):
    root = tmp_path_factory.mktemp("timeout_pool")
    os.environ["RUSTVELLO_TEST_TIMEOUT_DB"] = str(root / "pool.db")
    os.environ["RUSTVELLO_TEST_TIMEOUT_DIR"] = str(root)
    module = importlib.import_module("_timeout_pool_app")
    module.app.run(num_processes=1, block=False, idle_sleep_ms=10)
    try:
        yield module, root
    finally:
        module.app.stop()


def _warm(module) -> None:
    """Make sure an idle worker process is up, so starting one is not part of a deadline."""
    module.ping().result(timeout=60)


def _wait_file(path: Path, timeout: float = 10.0) -> str:
    deadline = time.monotonic() + timeout
    while not path.exists():
        assert time.monotonic() < deadline, f"{path.name} was never written"
        time.sleep(0.02)
    return path.read_text()


@needs_sigalrm
def test_process_body_in_sleep_gets_the_exception_near_the_deadline(pool) -> None:
    module, root = pool
    _warm(module)
    invocation = module.sleeps_then_cleans_up("sleep_cleanup")
    with pytest.raises(RuntimeError, match="TaskTimeoutError"):
        invocation.result(timeout=30)
    seconds_in_body = float(_wait_file(root / "sleep_cleanup"))
    assert 0.25 <= seconds_in_body < 1.3, f"interrupted after {seconds_in_body:.2f}s, deadline 0.3s"


@needs_sigalrm
def test_process_body_that_catches_the_exception_and_returns_succeeds(pool) -> None:
    module, _ = pool
    _warm(module)
    invocation = module.catches_and_returns()
    assert invocation.result(timeout=30) == "cleaned up"


@needs_sigalrm
def test_process_body_that_ignores_the_exception_is_killed_after_the_grace(pool) -> None:
    module, root = pool
    _warm(module)
    started = time.monotonic()
    invocation = module.ignores_the_timeout("ignored")
    with pytest.raises(RuntimeError, match="grace period"):
        invocation.result(timeout=30)
    assert time.monotonic() - started < 10, "the worker process was not killed after the grace"
    assert _wait_file(root / "ignored") == "caught"
    # the killed worker is replaced
    assert module.ping().result(timeout=60) != os.getpid()


@needs_sigalrm
def test_process_async_body_runs_finally(pool) -> None:
    module, root = pool
    _warm(module)
    invocation = module.async_sleeps("async_finally")
    with pytest.raises(RuntimeError, match="TaskTimeoutError"):
        invocation.result(timeout=30)
    assert _wait_file(root / "async_finally") == "finally"
