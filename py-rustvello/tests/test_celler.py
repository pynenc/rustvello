"""Celler as the backend of a Python app: one process with a folder, and what a second one is told."""

import subprocess
import sys

import pytest

from rustvello import App, ConfigurationError, InvocationId


def _app(folder, **arguments):
    app = App(app_id="celler", backend="celler", celler_url=str(folder), **arguments)

    @app.task
    def add(x: int, y: int) -> int:
        return x + y

    return app, add


@pytest.mark.parametrize("url", ["memory:", "folder"])
def test_a_worker_with_threads_runs_a_task(tmp_path, url):
    app, add = _app(url if url == "memory:" else tmp_path / "tasks.celler")
    app.run(block=False)
    try:
        assert add(1, 2).result(timeout=20) == 3
    finally:
        app.stop()


def _submit_in_every_way(app):
    @app.task
    def total(x: int, y: int) -> int:
        return x + y

    one = total(1, 2)
    return [
        one,
        total.submit_with_id(InvocationId(), x=1, y=2),
        *total.submit_many([{"x": 1, "y": 2}, {"x": 3, "y": 4}]),
    ], one.then(total, y=1)


def test_a_run_says_what_it_was_saved_on(tmp_path):
    # Without a refuge a slow moment of this machine is not "memory".
    app, _ = _app(tmp_path / "tasks.celler", celler_settings={"refuge": False})
    runs, step = _submit_in_every_way(app)
    assert [run.saved_on for run in runs] == ["disk"] * 4
    assert step.saved_on is None  # no submit
    with pytest.raises(AttributeError):
        runs[0].saved_on = "memory"


def test_other_stores_do_not_say_what_a_run_was_saved_on(tmp_path):
    sqlite = App(app_id="saved", backend="sqlite", db_path=str(tmp_path / "tasks.db"))
    in_memory, _ = _app("memory:")
    for app in (sqlite, in_memory):
        runs, step = _submit_in_every_way(app)
        assert [run.saved_on for run in [*runs, step]] == [None] * 5


def test_submissions_and_finishes_are_one_step(tmp_path):
    app, _ = _app(tmp_path / "tasks.celler")
    app.require_crash_consistent_publication()


_OTHER_PROCESS = """
import sys
from rustvello import App

App(app_id="celler", backend="celler", celler_url=sys.argv[1])
"""


def _open_elsewhere(folder):
    return subprocess.run(
        [sys.executable, "-c", _OTHER_PROCESS, str(folder)], capture_output=True, text=True, timeout=60, check=False
    )


def test_a_second_process_is_told_to_start_a_keeper(tmp_path):
    folder = tmp_path / "tasks.celler"
    app, _ = _app(folder)
    refused = _open_elsewhere(folder)
    assert refused.returncode != 0
    assert "only one process can open it" in refused.stderr
    assert "rustvello celler serve --folder" in refused.stderr
    assert app.backend == "celler"


def test_the_folder_is_free_when_its_process_has_ended(tmp_path):
    folder = tmp_path / "tasks.celler"
    first = _open_elsewhere(folder)
    assert first.returncode == 0, first.stderr
    _app(folder)


def test_worker_processes_cannot_share_a_folder(tmp_path):
    app, _ = _app(tmp_path / "tasks.celler", import_path="tasks:app")
    with pytest.raises(ValueError, match="rustvello celler serve --folder"):
        app.run(num_processes=2, block=False)


def test_an_unknown_setting_is_refused(tmp_path):
    with pytest.raises(ValueError, match="memory_byte"):
        _app(tmp_path / "tasks.celler", celler_settings={"memory_byte": 1})


def test_a_wrong_url_is_refused():
    with pytest.raises(ConfigurationError):
        _app("celler://")
