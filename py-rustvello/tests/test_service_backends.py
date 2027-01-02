"""A task runs, retries and returns its result on MongoDB (alone and with RabbitMQ), PostgreSQL and Redis.

Each case needs the disposable servers named by ``RUSTVELLO_MONGODB_URI``, ``RUSTVELLO_RABBITMQ_URI``,
``RUSTVELLO_POSTGRES_DSN`` and ``RUSTVELLO_REDIS_URI``: ``make test-python-services`` starts them.
"""

import os
import uuid

import pytest

from rustvello import App, Retry

from ._wait import wait_until

MONGODB = os.environ.get("RUSTVELLO_MONGODB_URI", "")
RABBITMQ = os.environ.get("RUSTVELLO_RABBITMQ_URI", "")
POSTGRES = os.environ.get("RUSTVELLO_POSTGRES_DSN", "")
REDIS = os.environ.get("RUSTVELLO_REDIS_URI", "")


def _on(name, *servers, **options):
    """One case, skipped unless every server it needs is named."""
    missing = pytest.mark.skipif(not all(servers), reason=f"no servers for {name}")
    return pytest.param(options, id=name, marks=missing)


@pytest.mark.parametrize(
    "options",
    [
        _on("mongo", MONGODB, backend="mongo", mongo_url=MONGODB),
        _on(
            "mongo+rabbitmq",
            MONGODB,
            RABBITMQ,
            backend="mongo",
            mongo_url=MONGODB,
            broker="rabbitmq",
            rabbitmq_url=RABBITMQ,
        ),
        _on("postgres", POSTGRES, backend="postgres", postgres_url=POSTGRES),
        _on("redis", REDIS, backend="redis", redis_url=REDIS),
    ],
)
def test_task_retries_and_returns_its_result(options):
    # Its own database, schema or keys: every backend keeps apps apart by their id.
    name = f"services_{uuid.uuid4().hex[:12]}"
    app = App(app_id=name, mongo_db=name, **options)
    attempts = []

    @app.task(max_retries=1)
    def add(x: int, y: int) -> int:
        attempts.append((x, y))
        if len(attempts) == 1:
            raise Retry(delay=0)
        return x + y

    run = add(1, 2)
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)

    def finished():
        runner.run_one()
        return run.status.is_terminal()

    wait_until("the end of the run", finished)
    assert run.result(timeout=10) == 3
    assert attempts == [(1, 2), (1, 2)]
