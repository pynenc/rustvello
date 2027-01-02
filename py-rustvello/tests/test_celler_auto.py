"""``celler_url="auto:<folder>"``: processes of one machine share a store, and nobody starts anything for it."""

import json
import os
import signal
import subprocess
import sys
from contextlib import suppress

import pytest

from ._wait import wait_until

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="ends the keeper with a signal")

_TASKS = """
import os
from rustvello import App

app = App(app_id="shop", backend="celler", celler_url="auto:./tasks.celler", celler_settings={"linger_seconds": LINGER})

@app.task
def where(x: int) -> list[int]:
    return [x, os.getpid()]
"""


def _write_tasks(folder, linger):
    """The tasks; their keeper ends *linger* seconds after its last client."""
    (folder / "shop_tasks.py").write_text(_TASKS.replace("LINGER", str(linger)))


@pytest.fixture
def folder(tmp_path):
    """A folder with the tasks; the keeper that they start is gone after the test."""
    _write_tasks(tmp_path, linger=3)
    yield tmp_path
    # One that is starting right now ends by itself, 3 seconds after its last client.
    with suppress(FileNotFoundError, ProcessLookupError):
        os.kill(_keeper(tmp_path)["pid"], signal.SIGKILL)


def _keeper(folder):
    return json.loads((folder / "tasks.celler" / "auto" / "keeper.json").read_text())


def _submit(folder, x):
    code = f"from shop_tasks import where; print(*where({x}).result(timeout=40))"
    done = subprocess.run(
        [sys.executable, "-c", code], cwd=folder, capture_output=True, text=True, timeout=90, check=False
    )
    assert done.returncode == 0, done.stderr
    return [int(word) for word in done.stdout.splitlines()[-1].split()]


def test_a_task_goes_from_one_process_to_another_also_after_the_keeper_was_killed(folder):
    with subprocess.Popen(
        [sys.executable, "-m", "rustvello.worker", "shop_tasks:app", "--workers", "1"], cwd=folder
    ) as worker:
        try:
            # Both may be the first one.
            assert _submit(folder, 1) == [1, worker.pid]
            first = _keeper(folder)["pid"]
            assert first not in (worker.pid, os.getpid())
            os.kill(first, signal.SIGKILL)
            assert _submit(folder, 2) == [2, worker.pid]
            assert _keeper(folder)["pid"] != first
        finally:
            worker.kill()


def test_the_keeper_ends_when_nobody_uses_it(folder):
    _write_tasks(folder, linger=1)
    announce = folder / "tasks.celler" / "auto" / "keeper.json"
    # The client looks itself: after its end the keeper may be gone at any moment.
    code = f"from shop_tasks import app; import os; print(app.backend, os.path.exists({str(announce)!r}))"
    done = subprocess.run(
        [sys.executable, "-c", code], cwd=folder, capture_output=True, text=True, timeout=90, check=False
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == ["celler", "True"]
    wait_until("the end of the keeper", lambda: not announce.exists())
