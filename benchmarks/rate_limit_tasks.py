"""The tasks of ``rate_limits.py``, imported by its client and by its worker process."""

from __future__ import annotations

import os
import time

from rustvello import App

BACKEND = os.environ["BENCH_BACKEND"]
LOCATION = os.environ["BENCH_LOCATION"]
LOCATION_OPTION = {
    "sqlite": "db_path",
    "postgres": "postgres_url",
    "redis": "redis_url",
    "mongo": "mongo_url",
    "mongo3": "mongo_url",
}

app = App(app_id="ratebench", backend=BACKEND, **{LOCATION_OPTION[BACKEND]: LOCATION})


@app.task
def unlimited(n: int) -> float:
    return time.time()


# The highest limit there is: the database is meant to be slower than that.
@app.task(rate_limit="1000/s", rate_limit_burst=100)
def one_key(n: int) -> float:
    return time.time()


@app.task(rate_limit="1000/s", rate_limit_burst=100, rate_limit_by="keys", key_arguments=["customer"])
def many_keys(customer: int, n: int) -> float:
    return time.time()


# One start; everything else that is submitted waits.
@app.task(rate_limit="1/d")
def waits(n: int) -> float:
    return time.time()
