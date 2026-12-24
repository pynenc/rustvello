"""The benchmark's tasks, defined once per system. ``BENCH_SYSTEM`` selects the system.

Worker processes import this module:

* Rustvello: ``python -m rustvello.worker bench_tasks:app --workers 4``
* Celery:    ``celery -A bench_tasks worker --concurrency 4 --pool prefork``
* DBOS:      ``python dbos_worker.py`` (calls :func:`serve_dbos`)

All get the same durability: every accepted task and every result is written to
storage that fsyncs (see README.md, "What is compared").
"""

from __future__ import annotations

import os
import pathlib
import time

SYSTEM = os.environ.get("BENCH_SYSTEM", "rustvello-sqlite")
# Seconds without a heartbeat (Rustvello) or acknowledgement (Celery on Redis)
# before a running task is handed to another worker.
RECOVER_AFTER = int(os.environ.get("BENCH_RECOVER_AFTER", "5"))


def _stamp(sent: float) -> float:
    return time.time()


def _slow(seconds: float, marker: str) -> float:
    with pathlib.Path(marker).open("a") as f:  # one line per execution: at-least-once is visible
        f.write(f"{os.getpid()} {time.time()}\n")
        f.flush()
        os.fsync(f.fileno())
    time.sleep(seconds)
    return time.time()


if SYSTEM.startswith("rustvello"):
    from rustvello import App, AppConfig

    config = AppConfig(
        app_id="bench",
        heartbeat_interval_seconds=1,
        runner_dead_after_seconds=RECOVER_AFTER,
        recovery_check_interval_seconds=1,
    )
    if SYSTEM == "rustvello-sqlite":
        app = App(
            app_id="bench",
            backend="sqlite",
            db_path=os.environ["BENCH_SQLITE_PATH"],
            sqlite_synchronous="FULL",
            config=config,
        )
    elif SYSTEM == "rustvello-postgres":
        app = App(app_id="bench", backend="postgres", postgres_url=os.environ["BENCH_POSTGRES_URL"], config=config)
    elif SYSTEM == "rustvello-redis":
        app = App(app_id="bench", backend="redis", redis_url=os.environ["BENCH_REDIS_URL"], config=config)
    elif SYSTEM == "rustvello-mongo":
        app = App(app_id="bench", backend="mongo", mongo_url=os.environ["BENCH_MONGO_URL"], config=config)
    elif SYSTEM == "rustvello-rabbitmq":  # carries only the queue; the rest is in MongoDB
        app = App(
            app_id="bench",
            backend="mongo",
            mongo_url=os.environ["BENCH_MONGO_URL"],
            broker="rabbitmq",
            rabbitmq_url=os.environ["BENCH_AMQP_URL"],
            config=config,
        )
    else:
        raise ValueError(f"unknown system {SYSTEM}")

    stamp = app.task(_stamp)
    slow = app.task(_slow)

elif SYSTEM.startswith("celery"):
    from celery import Celery

    if SYSTEM == "celery-redis":
        broker = backend = os.environ["BENCH_REDIS_URL"]
        transport = {"visibility_timeout": RECOVER_AFTER}
    elif SYSTEM == "celery-rabbitmq":
        broker = os.environ["BENCH_AMQP_URL"]
        backend = "db+" + os.environ["BENCH_CELERY_DB_URL"]
        transport = {"confirm_publish": True}
    else:
        raise ValueError(f"unknown system {SYSTEM}")

    app = Celery("bench_tasks", broker=broker, backend=backend)
    app.conf.update(
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        broker_transport_options=transport,
        result_backend_transport_options={"visibility_timeout": RECOVER_AFTER},
        broker_connection_retry_on_startup=True,
        worker_hijack_root_logger=False,
        task_serializer="json",
        result_serializer="json",
    )
    stamp = app.task(_stamp, name="bench_tasks.stamp")
    slow = app.task(_slow, name="bench_tasks.slow")

elif SYSTEM == "dbos-postgres":
    import threading

    from dbos import DBOS

    DBOS_APP = "rvbench-worker"
    DBOS_QUEUE = "bench"

    # A queued DBOS workflow without steps is the closest match to a task: its
    # input and its result are saved, and its body runs again after a crash. A step
    # inside it would cost DBOS one more database write per task.
    stamp = DBOS.workflow(name="stamp")(_stamp)
    slow = DBOS.workflow(name="slow")(_slow)

    def serve_dbos() -> None:
        """The worker service of DBOS's own example (docs.dbos.dev/python/examples/queue-worker)."""
        slots = int(os.environ["BENCH_DBOS_SLOTS"])
        DBOS(
            config={
                "name": DBOS_APP,
                "application_version": "1",
                # Fixed on purpose: without DBOS Conductor, a killed worker's workflows
                # are recovered by the next process that starts with the same id.
                "executor_id": "bench-1",
                "system_database_url": os.environ["BENCH_DBOS_URL"],
                "log_level": "WARNING",
            }
        )
        DBOS.launch()
        DBOS.register_queue(
            DBOS_QUEUE,
            worker_concurrency=slots or None,  # 0: no limit, the default of DBOS
            polling_interval_sec=int(os.environ["BENCH_DBOS_POLL_MS"]) / 1000,
        )
        threading.Event().wait()

else:
    raise ValueError(f"unknown system {SYSTEM}")
