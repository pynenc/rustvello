"""``TaskHandle.submit_many``: one call, many invocations."""

import pytest

from rustvello import App


def _app(tmp_path=None, **kwargs):
    if tmp_path is None:
        app = App(app_id="many-memory", **kwargs)
    else:
        app = App(app_id="many", backend="sqlite", db_path=str(tmp_path / "many.db"), **kwargs)

    @app.task
    def add(x: int, y: int = 10) -> int:
        return x + y

    return app, add


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
def test_results_come_back_in_order(backend, tmp_path):
    app, add = _app(tmp_path if backend == "sqlite" else None)
    invocations = add.submit_many([{"x": n, "y": n} for n in range(20)] + [{"x": 1}])
    app.run(num_workers=2, block=False)
    try:
        assert app.wait_results(invocations, timeout=30) == [2 * n for n in range(20)] + [11]
    finally:
        app.stop()


def test_wrong_arguments_submit_nothing(tmp_path):
    app, add = _app(tmp_path)
    with pytest.raises(TypeError):
        add.submit_many([{"x": 1}, {"z": 2}])
    assert app.queue_depth() == 0
    assert add.submit_many([]) == []


def test_a_failure_after_the_first_block_says_how_many_were_saved(tmp_path):
    app, add = _app(tmp_path, max_payload_size=100_000)
    calls = [{"x": 1}] * 600
    calls[550] = {"x": "x" * 200_000}
    with pytest.raises(Exception, match="500 of 600 tasks were submitted") as error:
        add.submit_many(calls)
    assert (error.value.submitted, error.value.total) == (500, 600)
    assert type(error.value.__cause__).__name__ == "PayloadTooLargeError"
    assert app.queue_depth() == 500


def test_inline_mode_runs_every_call():
    _, add = _app(dev_mode_force_sync=True)
    assert [i.result(timeout=5) for i in add.submit_many([{"x": 1}, {"x": 2}])] == [11, 12]
