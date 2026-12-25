"""What a rate limit costs: starts per second on five databases, about a minute each.

    make bench-rate-limits
    make bench-rate-limits BENCH_ARGS="--databases sqlite postgres"

Per database, each time with one worker of 4 slots and tasks that do nothing:

1. **no limit**: 1000 runs of a task without a limit;
2. **one key**: 1000 runs that share one limit, so every start changes the same row.
   The limit is 1000 starts a second, the highest there is, so a figure close to that
   shows the limit and not the database;
3. **100 keys**: 1000 runs, 10 for each value of the key;
4. **no limit, backlog**: as 1, while runs of another task wait for their rate.

The runs are submitted before the worker starts. The figure is the number of starts
divided by the time between the first and the last body.

The backlog is 98,000 runs: PostgreSQL and Redis refuse new runs over 100,000 queued
ones by default. Where submitting them takes longer than ``--fill-seconds``, the backlog
is what was submitted by then, and the table says how much that is.

It needs Docker for all but SQLite, and the installed extension of this checkout. One
database runs at a time. Its container, with the data, and all files are removed at the
end, also after Ctrl-C or a failure. After a crash of this script itself:
``docker stop $(docker ps -q --filter label=rustvello-rate-bench)``.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any, NamedTuple

HERE = Path(__file__).resolve().parent
LABEL = "rustvello-rate-bench"

SLOTS = 4
RUNS = 1000
KEYS = 100
BACKLOG = 98_000
SUBMITTERS = 4
BLOCK = 500  # what SQLite, PostgreSQL and MongoDB save in one transaction


class Server(NamedTuple):
    """A database in a container, as durable as those of run.py."""

    port: int
    url: str
    ready: list[str]  # succeeds in the container once it can be used
    run: list[str]  # options of the container, image, command


# Not in memory and with a small cache: Docker often has 4 GB for everything.
MONGO_CACHE = ["--wiredTigerCacheSizeGB", "0.5"]
START_REPLICA_SET = (
    'try { rs.initiate({_id: "rs", members: [{_id: 0, host: "localhost:27017"}]}) } catch (e) {}; '
    "quit(db.hello().isWritablePrimary ? 0 : 1)"
)

DATABASES: dict[str, tuple[str, Server | None]] = {
    "sqlite": ("sqlite", None),
    "postgres": (
        "postgres",
        Server(
            5432,
            "postgresql://bench:bench@{address}/bench",
            # Over TCP: during its first start the image runs a server without it.
            ["pg_isready", "-h", "127.0.0.1", "-U", "bench"],
            ["-e", "POSTGRES_USER=bench", "-e", "POSTGRES_PASSWORD=bench", "postgres:16"],
        ),
    ),
    "redis": (
        "redis",
        Server(
            6379,
            "redis://{address}/0",
            ["redis-cli", "ping"],
            ["redis:7.4.1-alpine", "redis-server", "--appendonly", "yes", "--appendfsync", "always", "--save", ""],
        ),
    ),
    "mongodb": (
        "mongo",
        Server(
            27017,
            "mongodb://{address}/?directConnection=true&w=1&journal=true",
            ["mongosh", "--quiet", "--eval", START_REPLICA_SET],
            ["mongo:8.0.17", "--replSet", "rs", "--oplogSize", "990", *MONGO_CACHE],
        ),
    ),
    "mongodb3": (
        "mongo3",
        Server(
            27017,
            "mongodb://{address}/?w=1&journal=true",
            ["mongo", "--quiet", "--eval", "quit(db.runCommand({ping: 1}).ok ? 0 : 1)"],
            ["mongo:3.6", *MONGO_CACHE],
        ),
    ),
}


def say(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


# --- one database, in an interpreter of its own -----------------------------------------


@contextmanager
def worker() -> Iterator[None]:
    command = [
        sys.executable, "-m", "rustvello.worker", "rate_limit_tasks:app",
        "--workers", str(SLOTS), "--no-triggers", "--idle-sleep-ms", "5",
    ]  # fmt: skip
    process = subprocess.Popen(command, cwd=HERE, stdout=subprocess.DEVNULL)
    try:
        yield
    finally:
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def starts_per_second(app: Any, task: Any, calls: list[Mapping[str, Any]]) -> float:
    runs = task.submit_many(calls)
    with worker():
        times = sorted(app.wait_results(runs, timeout=300, poll_interval=0.2))
    return (len(times) - 1) / (times[-1] - times[0])


def fill(task: Any, seconds: float) -> int:
    """Submit the backlog until it is complete or the time is over; how many runs it has."""
    deadline = time.monotonic() + seconds

    def submit(first: int) -> int:
        if time.monotonic() > deadline:
            return 0
        return len(task.submit_many([{"n": n} for n in range(first, first + BLOCK)]))

    submitters = ThreadPoolExecutor(SUBMITTERS)
    try:
        return sum(submitters.map(submit, range(0, BACKLOG, BLOCK)))
    finally:
        submitters.shutdown(cancel_futures=True)  # after a failure, do not submit the rest


def measure(fill_seconds: float) -> dict[str, float]:
    import rate_limit_tasks as tasks

    app = tasks.app
    numbered: list[Mapping[str, Any]] = [{"n": n} for n in range(RUNS)]
    result = {
        "no limit": starts_per_second(app, tasks.unlimited, numbered),
        "one key": starts_per_second(app, tasks.one_key, numbered),
        "many keys": starts_per_second(app, tasks.many_keys, [{"customer": n % KEYS, "n": n} for n in range(RUNS)]),
    }
    started = time.monotonic()
    result["backlog"] = fill(tasks.waits, fill_seconds)
    result["fill"] = result["backlog"] / (time.monotonic() - started)
    result["beside backlog"] = starts_per_second(app, tasks.unlimited, numbered)
    return result


# --- all databases ----------------------------------------------------------------------


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, stdout=subprocess.PIPE, text=True).stdout.strip()


@contextmanager
def running(server: Server) -> Iterator[str]:
    """The address of a new container. Docker removes it, with its data, when it stops."""
    port = f"127.0.0.1::{server.port}"
    container = docker("run", "-d", "--rm", "--label", LABEL, "-p", port, *server.run)
    try:
        deadline = time.monotonic() + 90
        check = ["docker", "exec", container, *server.ready]
        while subprocess.run(check, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode != 0:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{server.run} is not ready:\n{docker('logs', '--tail', '20', container)}")
            time.sleep(0.5)
        yield server.url.format(address=docker("port", container, str(server.port)).splitlines()[0])
    finally:
        docker("stop", "-t", "5", container)


def run_one(backend: str, location: str, fill_seconds: float) -> dict[str, float]:
    """``measure`` in a new interpreter: nothing of the database before stays connected."""
    env = {**os.environ, "BENCH_BACKEND": backend, "BENCH_LOCATION": location}
    command = [sys.executable, str(HERE / "rate_limits.py"), "--one", "--fill-seconds", str(fill_seconds)]
    process = subprocess.Popen(command, cwd=HERE, env=env, stdout=subprocess.PIPE, text=True)
    try:
        output, _ = process.communicate()
    finally:
        if process.poll() is None:
            process.terminate()  # it stops its worker
            process.wait()
    if process.returncode != 0:
        raise RuntimeError(f"exit code {process.returncode}, see the output above")
    return dict(json.loads(output.splitlines()[-1]))


def run_database(name: str, fill_seconds: float) -> dict[str, float]:
    backend, server = DATABASES[name]
    if server is not None:
        with running(server) as location:
            return run_one(backend, location, fill_seconds)
    # Beside this file: /tmp is often kept in memory on Linux.
    with tempfile.TemporaryDirectory(prefix=".rate-bench-", dir=HERE) as directory:
        return run_one(backend, str(Path(directory) / "bench.db"), fill_seconds)


COLUMNS: dict[str, Callable[[dict[str, float]], float]] = {
    "No limit": lambda result: result["no limit"],
    "One key": lambda result: result["one key"],
    f"{KEYS} keys": lambda result: result["many keys"],
    "No limit, backlog": lambda result: result["beside backlog"],
    "Runs in the backlog": lambda result: result["backlog"],
    "Backlog submitted per s": lambda result: result["fill"],
}


def table(results: dict[str, dict[str, float]]) -> str:
    rows = [["Starts per second", *COLUMNS], ["---"] * (len(COLUMNS) + 1)]
    for name, result in results.items():
        rows.append([name, *(f"{value(result):,.0f}" for value in COLUMNS.values())])
    return "\n".join(f"| {' | '.join(row)} |" for row in rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--databases", nargs="+", choices=DATABASES, default=list(DATABASES))
    parser.add_argument("--fill-seconds", type=float, default=30, help="longest time to submit the backlog")
    parser.add_argument("--one", action="store_true", help=argparse.SUPPRESS)  # internal
    args = parser.parse_args()
    # A termination becomes an exception, so everything is removed.
    signal.signal(signal.SIGTERM, lambda number, _frame: sys.exit(128 + number))
    if args.one:
        print(json.dumps(measure(args.fill_seconds)))
        return 0

    results: dict[str, dict[str, float]] = {}
    failed = False
    for name in args.databases:
        started = time.monotonic()
        try:
            results[name] = run_database(name, args.fill_seconds)
        except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
            failed = True
            say(f"{name}: FAILED: {error}")
        else:
            say(f"{name}: {time.monotonic() - started:.0f} s")
    print(table(results))
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
