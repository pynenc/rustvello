"""Large arguments and results: any size up to ``max_payload_size``, on every backend.

Values of 64 KiB or more are compressed and kept in the backend's payload store;
the records hold a reference. Python still passes and reads plain values.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from rustvello import App, PayloadTooLarge, PayloadTooLargeError


def _rows(count: int = 5_000) -> list[dict[str, Any]]:
    """Many small records, like a client's export (about 470 KB as JSON)."""
    return [
        {"id": i, "name": f"row-{i:06d}", "ok": i % 2 == 0, "score": i * 1.5, "tags": ["a", "b"], "k": "v"}
        for i in range(count)
    ]


def _app(backend: str, tmp_path: Any, **kwargs: Any) -> App:
    if backend == "sqlite":
        return App(
            app_id=f"large_{backend}",
            dev_mode_force_sync=False,
            backend="sqlite",
            db_path=str(tmp_path / "large.db"),
            **kwargs,
        )
    return App(app_id=f"large_{backend}", dev_mode_force_sync=False, **kwargs)


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
def test_a_large_argument_and_result_round_trip(backend: str, tmp_path: Any) -> None:
    app = _app(backend, tmp_path)

    @app.task
    def echo_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return rows

    rows = _rows()
    assert len(json.dumps(rows)) > 5 * 64 * 1024, "far more than what stays in the record"
    app.run(num_workers=1, block=False, idle_sleep_ms=5)
    try:
        invocation = echo_rows.submit(rows=rows)
        assert invocation.result(timeout=120) == rows
        # The state backend reads the stored value back as text.
        assert app._backend_objects is not None
        stored = app._backend_objects["state_backend"].get_result(str(invocation.id))
        assert stored is not None
        assert json.loads(stored) == rows
    finally:
        app.stop()


def test_an_argument_over_max_payload_size_fails_at_submit(tmp_path: Any) -> None:
    app = _app("memory", tmp_path, max_payload_size=1000)

    @app.task
    def echo(text: str) -> str:
        return text

    assert PayloadTooLarge is PayloadTooLargeError
    with pytest.raises(PayloadTooLargeError) as raised:
        echo.submit(text="a" * 2000)
    message = str(raised.value)
    assert 'argument "text"' in message
    assert "more than the largest payload allowed (1000 bytes, PayloadConfig::max_payload_size)" in message
    assert raised.value.limit == 1000
    assert raised.value.size == 2002  # the JSON text, quotes included
