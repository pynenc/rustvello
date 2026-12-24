"""A separate broker is refused at once when the backend needs its own queue."""

import pytest

from rustvello import App


def test_rabbitmq_next_to_sqlite_fails_when_the_app_is_created(tmp_path):
    with pytest.raises(Exception, match="RabbitMQ works with the MongoDB and memory backends only"):
        App(app_id="mixed", backend="sqlite", db_path=str(tmp_path / "tasks.db"), broker="rabbitmq")


def test_rabbitmq_next_to_memory_is_accepted():
    App(app_id="mixed", backend="memory", broker="rabbitmq")
