"""A task runs, retries and returns its result on MongoDB, alone and with RabbitMQ.

Needs the servers named by ``RUSTVELLO_MONGODB_URI`` and ``RUSTVELLO_RABBITMQ_URI``:
``make test-python-services`` starts them.
"""

import os
import time
import uuid

import pytest

from rustvello import App, Retry

MONGODB = os.environ.get("RUSTVELLO_MONGODB_URI", "")
RABBITMQ = os.environ.get("RUSTVELLO_RABBITMQ_URI", "")


@pytest.mark.parametrize(
    "broker",
    [
        pytest.param(None, id="mongo", marks=pytest.mark.skipif(not MONGODB, reason="no MongoDB")),
        pytest.param(
            "rabbitmq",
            id="mongo+rabbitmq",
            marks=pytest.mark.skipif(not (MONGODB and RABBITMQ), reason="no MongoDB and RabbitMQ"),
        ),
    ],
)
def test_task_retries_and_returns_its_result(broker):
    name = f"services_{uuid.uuid4().hex[:12]}"
    app = App(
        app_id=name, backend="mongo", mongo_url=MONGODB, mongo_db=name, broker=broker, rabbitmq_url=RABBITMQ or None
    )
    attempts = []

    @app.task(max_retries=1)
    def add(x: int, y: int) -> int:
        attempts.append((x, y))
        if len(attempts) == 1:
            raise Retry(delay=0)
        return x + y

    run = add(1, 2)
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + 60
    while not run.status.is_terminal():
        assert time.monotonic() < deadline, f"still {run.status}"
        if not runner.run_one():
            time.sleep(0.02)

    assert run.result(timeout=10) == 3
    assert attempts == [(1, 2), (1, 2)]
