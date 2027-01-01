"""``timeout`` raises inside the body first; ``timeout_grace`` later the attempt is abandoned.

Covers worker threads (``PyThreadState_SetAsyncExc``), coroutines (cancellation
reported as ``TaskTimeoutError``) and worker processes (``SIGALRM``).
"""

import asyncio
import importlib
import os
import signal
import sys
import threading
import time
from pathlib import Path

import pytest

import rustvello
from rustvello import App, TaskTimeoutError
from rustvello.rustvello import on_attempt_timeout

sys.path.insert(0, str(Path(__file__).parent))

GRACE = 30.0
# Well before the end of the grace: the exception ended the body, not the runner that gave up.
AT_THE_DEADLINE = GRACE / 2


def _run_one(app: App) -> float:
    """Run one invocation on a single worker thread; return the wall time it took."""
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    started = time.monotonic()
    assert runner.run_one()
    return time.monotonic() - started


def test_exception_is_exported_under_its_own_name_only() -> None:
    assert rustvello.TaskTimeoutError is TaskTimeoutError
    assert not hasattr(rustvello, "SoftTimeLimitExceeded")
    assert issubclass(TaskTimeoutError, rustvello.rustvello.TaskError)


# --- Worker threads ----------------------------------------------------------


def test_thread_body_in_a_python_loop_gets_the_exception_and_runs_finally() -> None:
    app = App(app_id="grace_thread_finally")
    events: list[str] = []

    @app.task(timeout=0.1, timeout_grace=GRACE)
    def spins() -> str:
        try:
            while True:
                pass
        finally:
            events.append("finally")

    invocation = spins()
    elapsed = _run_one(app)
    assert elapsed < AT_THE_DEADLINE, f"the body did not stop at its deadline ({elapsed:.2f}s)"
    assert events == ["finally"]
    with pytest.raises(RuntimeError, match="TaskTimeoutError"):
        invocation.result(timeout=1)


def test_thread_body_that_catches_the_exception_and_returns_succeeds() -> None:
    app = App(app_id="grace_thread_returns")

    @app.task(timeout=0.1, timeout_grace=GRACE)
    def spins() -> str:
        try:
            while True:
                pass
        except TaskTimeoutError:
            return "cleaned up"

    invocation = spins()
    assert _run_one(app) < AT_THE_DEADLINE
    assert invocation.result(timeout=1) == "cleaned up"
    assert str(invocation.status) == "SUCCESS"


def test_thread_body_that_raises_another_error_fails_with_it() -> None:
    app = App(app_id="grace_thread_other_error")

    @app.task(timeout=0.1, timeout_grace=GRACE, max_retries=2, retry_for=(KeyError,))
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


def test_a_deadline_right_after_the_thread_body_returned_changes_nothing() -> None:
    """The exception is for the body only: the same thread still writes the result as JSON."""
    app = App(app_id="grace_thread_returned")
    passed = threading.Event()

    class Slow(dict):
        def items(self):  # what ``json`` calls, after the body returned
            assert passed.wait(60), "the deadline never came"
            end = time.monotonic() + 0.05
            while time.monotonic() < end:  # an exception on its way to this thread lands here
                pass
            return super().items()

    @app.task(timeout=1.0, timeout_grace=GRACE)
    def quick() -> dict[str, int]:
        assert on_attempt_timeout(passed.set)
        return Slow(total=sum(range(1000)))

    invocation = quick()
    _run_one(app)
    assert passed.is_set()
    assert invocation.result(timeout=1) == {"total": sum(range(1000))}
    assert str(invocation.status) == "SUCCESS"


# --- Coroutines ----------------------------------------------------------------


def test_async_body_runs_finally_and_fails_with_task_timeout_error() -> None:
    app = App(app_id="grace_async_finally")
    events: list[str] = []

    @app.task(timeout=0.1, timeout_grace=GRACE)
    async def naps() -> str:
        try:
            await asyncio.sleep(60)
        finally:
            events.append("finally")
        return "never"

    invocation = naps()
    assert _run_one(app) < AT_THE_DEADLINE
    assert events == ["finally"]
    with pytest.raises(RuntimeError, match="TaskTimeoutError"):
        invocation.result(timeout=1)


def test_async_body_that_catches_the_cancellation_and_returns_succeeds() -> None:
    app = App(app_id="grace_async_returns")

    @app.task(timeout=0.1, timeout_grace=GRACE)
    async def naps() -> str:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            return "cleaned up"
        return "never"

    invocation = naps()
    assert _run_one(app) < AT_THE_DEADLINE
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


def _wait_file(path: Path, timeout: float = 60.0) -> str:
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
        invocation.result(timeout=60)
    seconds_in_body = float(_wait_file(root / "sleep_cleanup"))
    assert 0.25 <= seconds_in_body < AT_THE_DEADLINE, f"interrupted after {seconds_in_body:.2f}s, deadline 0.3s"


@needs_sigalrm
def test_process_body_that_catches_the_exception_and_returns_succeeds(pool) -> None:
    module, _ = pool
    _warm(module)
    invocation = module.catches_and_returns()
    assert invocation.result(timeout=60) == "cleaned up"


@needs_sigalrm
def test_process_body_that_ignores_the_exception_is_killed_after_the_grace(pool) -> None:
    module, root = pool
    _warm(module)
    started = time.monotonic()
    invocation = module.ignores_the_timeout("ignored")
    with pytest.raises(RuntimeError, match="grace period"):
        invocation.result(timeout=60)
    assert time.monotonic() - started < 30, "the worker process was not killed after the grace"
    assert _wait_file(root / "ignored") == "caught"
    # the killed worker is replaced
    assert module.ping().result(timeout=60) != os.getpid()


@needs_sigalrm
def test_process_async_body_runs_finally(pool) -> None:
    module, root = pool
    _warm(module)
    invocation = module.async_sleeps("async_finally")
    with pytest.raises(RuntimeError, match="TaskTimeoutError"):
        invocation.result(timeout=60)
    assert _wait_file(root / "async_finally") == "finally"
