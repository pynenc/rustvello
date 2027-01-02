"""Importable application for the worker-process timeout tests (imported by the worker children too).

Bodies record what they saw in files under ``RUSTVELLO_TEST_TIMEOUT_DIR`` (the
test's temporary directory), since they run in another process.
"""

import asyncio
import os
import time
from pathlib import Path

from rustvello import App, TaskTimeoutError

app = App(
    app_id="timeout_pool_test",
    backend="sqlite",
    db_path=os.environ["RUSTVELLO_TEST_TIMEOUT_DB"],
    import_path="_timeout_pool_app:app",
)


def _record(name: str, text: str) -> None:
    Path(os.environ["RUSTVELLO_TEST_TIMEOUT_DIR"], name).write_text(text)


@app.task
def ping() -> int:
    return os.getpid()


@app.task(timeout=0.3, timeout_grace=30.0)
def sleeps_then_cleans_up(marker: str) -> str:
    started = time.monotonic()
    try:
        time.sleep(60)
    finally:
        _record(marker, f"{time.monotonic() - started:.3f}")
    return "never"


@app.task(timeout=0.3, timeout_grace=30.0)
def catches_and_returns() -> str:
    try:
        time.sleep(60)
    except TaskTimeoutError:
        return "cleaned up"
    return "never"


@app.task(timeout=0.2, timeout_grace=0.5, retry_on_timeout=False)
def ignores_the_timeout(marker: str) -> str:
    try:
        time.sleep(60)
    except TaskTimeoutError:
        _record(marker, "caught")
        time.sleep(60)  # keeps running: killed with its process after the grace
    return "never"


@app.task(timeout=0.3, timeout_grace=30.0)
async def async_sleeps(marker: str) -> str:
    try:
        await asyncio.sleep(60)
    finally:
        _record(marker, "finally")
    return "never"
