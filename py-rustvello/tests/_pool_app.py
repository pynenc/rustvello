"""Importable application for the process-pool and waiting tests (imported by the worker children too)."""

import asyncio
import os
import time

from rustvello import App, Invocation, workflow_root
from rustvello.rustvello import InvocationId

app = App(
    app_id="process_pool_test",
    backend=os.environ.get("RUSTVELLO_TEST_POOL_BACKEND", "sqlite"),
    db_path=os.environ["RUSTVELLO_TEST_POOL_DB"],
    import_path="_pool_app:app",
)


@app.task(queue="cpu")
def worker_pid(delay: float) -> int:
    time.sleep(delay)
    return os.getpid()


@app.task(queue="cpu")
def spin(seconds: float) -> int:
    # CPU-bound on purpose: with threads the GIL would serialize this, with processes it runs in parallel
    deadline = time.perf_counter() + seconds
    count = 0
    while time.perf_counter() < deadline:
        count += 1
    return os.getpid()


@app.task(queue="cpu")
def boom(message: str) -> None:
    raise ValueError(message)


@app.task(queue="cpu")
def who_am_i(x: int) -> dict:
    current = app.current_invocation()
    assert current is not None
    return {
        "invocation_id": current.invocation_id,
        "task_key": current.task_key,
        "num_retries": current.num_retries,
        "arguments": current.arguments,
        "pid": os.getpid(),
    }


@app.task(queue="cpu")
async def who_am_i_in_a_thread() -> dict:
    return await asyncio.to_thread(who_am_i._func, 5)


@app.task(queue="cpu")
def crash_process() -> None:
    os._exit(3)


@app.task(queue="cpu", max_retries=3)
def paged() -> list:
    """Two retries through the worker protocol, each handing a cursor to the next attempt."""
    from rustvello import Retry

    current = app.current_invocation()
    assert current is not None
    seen = (current.carry or {}).get("seen", []) + [current.num_retries]
    if len(seen) < 3:
        raise Retry(carry={"seen": seen})
    return seen


# Tasks that wait for their children, one per way to wait. Used by test_waiting_slots.py.

WAIT_SECONDS = 20.0


@app.task(queue="cpu")
def double(n: int) -> int:
    return 2 * n


@app.task(queue="cpu")
def add_up(results: list[int]) -> int:
    return sum(results)


@app.task(queue="cpu")
def by_result(n: int) -> int:
    return double(n).result(timeout=WAIT_SECONDS) + double(n).result(timeout=WAIT_SECONDS)


@app.task(queue="cpu")
async def by_result_async(n: int) -> int:
    first = await double(n).result_async(timeout=WAIT_SECONDS)
    return first + await double(n).result_async(timeout=WAIT_SECONDS)


@app.task(queue="cpu")
async def by_gather(n: int) -> int:
    children = [double(n), double(n)]
    return sum(await asyncio.gather(*(child.result_async(timeout=WAIT_SECONDS) for child in children)))


@app.task(queue="cpu")
def by_wait_results(n: int) -> int:
    return sum(app.wait_results([double(n), double(n)], timeout=WAIT_SECONDS))


@app.task(queue="cpu")
async def by_thread(n: int) -> int:
    return sum(await asyncio.to_thread(app.wait_results, [double(n), double(n)], WAIT_SECONDS))


@app.task(queue="cpu")
def by_join(n: int) -> int:
    return app.when_all([double(n), double(n)]).then(add_up).result(timeout=WAIT_SECONDS)


@app.task(queue="cpu")
async def by_join_async(n: int) -> int:
    return await app.when_all([double(n), double(n)]).then(add_up).result_async(timeout=WAIT_SECONDS)


@app.task(queue="cpu")
def by_steps(n: int) -> int:
    # Neither step exists as a run yet: the lent slot has to find what holds them up.
    return double(n).then(double).then(same).result(timeout=WAIT_SECONDS)


@app.task(queue="cpu")
def same(value: int) -> int:
    return value


@app.workflow(queue="cpu")
def by_submit_step(n: int) -> int:
    root = workflow_root()
    children = [root.submit_step("first", double, n=n), root.submit_step("second", double, n=n)]
    return sum(app.wait_results(children, timeout=WAIT_SECONDS))


@app.task(queue="cpu")
def nested(depth: int) -> int:
    """How many tasks below this one were waited for, each by the one above it."""
    return 0 if depth == 0 else 1 + nested(depth - 1).result(timeout=WAIT_SECONDS)


@app.task(queue="cpu")
def waits_for_itself() -> None:
    current = app.current_invocation()
    assert current is not None
    Invocation(app, InvocationId.from_string(current.invocation_id)).result(timeout=WAIT_SECONDS)
