"""One repetition of the benchmark: Rustvello, Celery and DBOS with the same durability.

``run_all.py`` is the command for a complete, unattended measurement; it installs
the packages, starts the containers and calls this script once per system. To run
this script by hand (from the repository root, after ``make develop`` and
``make bench-up``)::

    uv run --no-sync --with-requirements benchmarks/requirements.txt \\
        python benchmarks/run.py --systems rustvello-sqlite celery-redis

Every system runs the same phases with 4 worker slots:

1. **latency**: ``--latency-tasks`` tasks, one in flight at a time, at most
   ``--rate`` per second; end-to-end = submit call -> result returned by the
   client's blocking wait (``--poll-ms`` where the client API polls). The task body
   stamps its finish time, which gives the submit -> executed part. Systems whose
   workers poll get a random pause of up to one poll interval before each submit;
   without it the submits line up with the polls and the result depends on luck.
2. **throughput**: ``--burst-tasks`` submitted one call after another; completed
   tasks per second from the first submit to the last task body finishing, then
   every result is read back. Worker CPU/memory and storage-container CPU are
   measured in this phase.
3. **bulk throughput**: the same burst through the system's own call for many
   tasks, where it has one (``Client.bulk_call``).
4. **idle**: CPU used in 10 s without work.
5. **recovery**: a 2-second task starts, the worker process group is SIGKILLed,
   a replacement worker starts at once; recovery = kill -> result observed.

Results go to ``benchmarks/results/<timestamp>.json`` and ``.md``.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import psutil

import bench_machine

HERE = Path(__file__).resolve().parent
# Working files live next to the harness: /tmp is often kept in memory on Linux, and
# a SQLite file there would never reach a disk.
WORK = HERE / ".work"
SYSTEMS = [
    "rustvello-sqlite",
    "rustvello-postgres",
    "rustvello-redis",
    "rustvello-mongo",
    "rustvello-rabbitmq",
    "celery-redis",
    "celery-rabbitmq",
    "dbos-postgres",
]
SLOTS = 4
# What a reader must know about a number that does not mean quite the same for a system.
NOTES = {
    "rustvello-redis": {"durability": "Best effort: these promises are not proven by process-kill tests."},
    "rustvello-mongo": {"durability": "Best effort: a submit is several writes, not one transaction."},
    "rustvello-rabbitmq": {
        "durability": "Best effort: a submit is several writes to MongoDB and one confirmed message, not one transaction.",
    },
    "dbos-postgres": {
        "recovery": (
            "The replacement worker starts with the same executor id, so DBOS recovers the workflow at "
            "startup. Without DBOS Conductor no other worker notices the death by itself."
        ),
    },
}


def ports() -> dict[str, int]:
    return {
        "redis": int(os.environ.get("RVBENCH_REDIS_PORT", "56379")),
        "amqp": int(os.environ.get("RVBENCH_AMQP_PORT", "55673")),
        "postgres": int(os.environ.get("RVBENCH_POSTGRES_PORT", "55433")),
        "mongo": int(os.environ.get("RVBENCH_MONGO_PORT", "57017")),
    }


def system_env(system: str, workdir: Path, args: argparse.Namespace) -> dict[str, str]:
    p = ports()
    env = dict(os.environ)
    env.update(
        BENCH_SYSTEM=system,
        BENCH_RECOVER_AFTER=str(args.recover_after),
        BENCH_IDLE_SLEEP_MS=str(args.idle_sleep_ms),
        BENCH_DBOS_POLL_MS=str(args.dbos_poll_ms),
        BENCH_DBOS_SLOTS=str(args.dbos_slots),
        BENCH_DBOS_URL=f"postgresql://bench:bench@127.0.0.1:{p['postgres']}/dbos",
        BENCH_SQLITE_PATH=str(workdir / "bench.sqlite"),
        BENCH_POSTGRES_URL=f"postgresql://bench:bench@127.0.0.1:{p['postgres']}/rustvello",
        BENCH_CELERY_DB_URL=f"postgresql+psycopg://bench:bench@127.0.0.1:{p['postgres']}/celery",
        BENCH_REDIS_URL=f"redis://127.0.0.1:{p['redis']}/0",
        # journal=true: acknowledged when it is in the journal on disk, like the others.
        BENCH_MONGO_URL=f"mongodb://127.0.0.1:{p['mongo']}/?w=1&journal=true",
        BENCH_AMQP_URL=f"amqp://guest:guest@127.0.0.1:{p['amqp']}//",
        PYTHONPATH=str(HERE) + os.pathsep + env.get("PYTHONPATH", ""),
        PYTHONUNBUFFERED="1",
    )
    if system.startswith("celery") and sys.platform == "darwin":
        # Without it, Celery 5.6 prefork children on macOS fail every task with
        # "not enough values to unpack (expected 3, got 0)" in fast_trace_task.
        env["FORKED_BY_MULTIPROCESSING"] = "1"
    return env


def reset_storage(system: str) -> None:
    """Start every system from empty storage."""
    databases = {"rustvello-postgres": "rustvello", "celery-rabbitmq": "celery", "dbos-postgres": "dbos"}
    if db := databases.get(system):
        for sql in (f"DROP DATABASE IF EXISTS {db} WITH (FORCE)", f"CREATE DATABASE {db}"):
            subprocess.run(
                ["docker", "exec", "rvbench-postgres", "psql", "-q", "-U", "bench", "-d", "bench", "-c", sql],
                check=True,
                stdout=subprocess.DEVNULL,
            )
    if system in ("celery-redis", "rustvello-redis"):
        subprocess.run(
            ["docker", "exec", "rvbench-redis", "redis-cli", "FLUSHALL"], check=True, stdout=subprocess.DEVNULL
        )
    if system in ("rustvello-mongo", "rustvello-rabbitmq"):
        drop = "db.getMongo().getDBNames().filter(n => n.startsWith('rustvello')).forEach(n => db.getSiblingDB(n).dropDatabase())"
        subprocess.run(
            ["docker", "exec", "rvbench-mongo", "mongosh", "--quiet", "--eval", drop],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    if system == "rustvello-rabbitmq":  # its queues are named after the app
        script = (
            'for q in $(rabbitmqctl -q --no-table-headers list_queues name); do rabbitmqctl -q delete_queue "$q"; done'
        )
        subprocess.run(
            ["docker", "exec", "rvbench-rabbitmq", "sh", "-c", script], check=True, stdout=subprocess.DEVNULL
        )
    if system == "celery-rabbitmq":
        subprocess.run(
            ["docker", "exec", "rvbench-rabbitmq", "rabbitmqctl", "-q", "purge_queue", "celery"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def worker_command(system: str) -> list[str]:
    if system.startswith("rustvello"):
        return [
            sys.executable, "-m", "rustvello.worker", "bench_tasks:app", "--workers", str(SLOTS), "--no-triggers",
            "--idle-sleep-ms", os.environ.get("BENCH_IDLE_SLEEP_MS", "50"),
        ]  # fmt: skip
    if system.startswith("dbos"):
        return [sys.executable, "dbos_worker.py"]
    return [
        sys.executable, "-m", "celery", "-A", "bench_tasks", "worker",
        "--concurrency", str(SLOTS), "--pool", "prefork", "--loglevel", "WARNING", "--without-gossip",
        "--without-mingle", "--without-heartbeat",
    ]  # fmt: skip


STARTED: list[subprocess.Popen[bytes]] = []


def start_worker(system: str, env: dict[str, str], log: Path) -> subprocess.Popen[bytes]:
    proc = subprocess.Popen(
        worker_command(system),
        cwd=HERE,
        env=env,
        stdout=log.open("ab"),
        stderr=subprocess.STDOUT,
        start_new_session=True,  # own process group: SIGKILL takes the prefork children too
    )
    STARTED.append(proc)
    return proc


def kill_worker(proc: subprocess.Popen[bytes]) -> None:
    if proc.returncode is not None:  # already reaped: its id may belong to another process by now
        return
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()


class Client:
    """Submit and wait through each system's own client API."""

    # The system's own call for many tasks, as shown in the results; None when it has none.
    bulk_call: str | None = None
    # Longest time an idle worker waits before it looks for work again (0: work is pushed to it).
    worker_poll_s = 0.0

    def __init__(self, tasks: Any, args: argparse.Namespace) -> None:
        self.tasks = tasks
        self.poll = args.poll_ms / 1000

    def submit_stamp(self) -> tuple[float, Any]:
        sent = time.time()
        return sent, self.submit("stamp", sent)

    def submit(self, name: str, *args: Any) -> Any:
        raise NotImplementedError

    def submit_bulk(self, count: int) -> list[Any]:
        raise NotImplementedError

    def ready(self, handle: Any) -> bool:
        raise NotImplementedError

    def wait(self, handle: Any, timeout: float = 300) -> Any:
        """Block for the result the way an application would (``--poll-ms`` where the API polls)."""
        raise NotImplementedError


class RustvelloClient(Client):
    def __init__(self, tasks: Any, args: argparse.Namespace) -> None:
        super().__init__(tasks, args)
        self.worker_poll_s = args.idle_sleep_ms / 1000
        if hasattr(tasks.stamp, "submit_many"):  # since 0.14.0
            blocks = tasks.SYSTEM in ("rustvello-sqlite", "rustvello-postgres")
            self.bulk_call = f"submit_many ({'one transaction per 500 tasks' if blocks else 'one task after another'})"

    def submit(self, name: str, *args: Any) -> Any:
        return getattr(self.tasks, name)(*args)

    def submit_bulk(self, count: int) -> list[Any]:
        return list(self.tasks.stamp.submit_many([{"sent": time.time()} for _ in range(count)]))

    def ready(self, handle: Any) -> bool:
        return bool(handle.status.is_terminal())

    def wait(self, handle: Any, timeout: float = 300) -> Any:
        return handle.result(timeout=timeout, poll_interval=self.poll)


class CeleryClient(Client):
    bulk_call = "group().apply_async() (one message per task)"

    def submit(self, name: str, *args: Any) -> Any:
        return getattr(self.tasks, name).delay(*args)

    def submit_bulk(self, count: int) -> list[Any]:
        from celery import group

        return list(group(self.tasks.stamp.s(time.time()) for _ in range(count)).apply_async().results)

    def ready(self, handle: Any) -> bool:
        return bool(handle.ready())

    def wait(self, handle: Any, timeout: float = 300) -> Any:
        # Redis: pushed through pub/sub; database backend: polled every ``interval``.
        return handle.get(timeout=timeout, interval=self.poll)


class DbosClient(Client):
    """``DBOSClient``, the way DBOS documents to enqueue from outside the worker's process."""

    bulk_call = "enqueue_in_transaction (one transaction, one insert per task)"

    def __init__(self, tasks: Any, args: argparse.Namespace) -> None:
        super().__init__(tasks, args)
        import sqlalchemy as sa
        from dbos import DBOS, DBOSClient

        self.worker_poll_s = args.dbos_poll_ms / 1000
        url = os.environ["BENCH_DBOS_URL"]
        DBOS.migrate(url)  # creates the tables, so the client can enqueue before the worker is up
        self.client = DBOSClient(system_database_url=url, application_name=tasks.DBOS_APP)
        self.engine = sa.create_engine(sa.make_url(url).set(drivername="postgresql+psycopg"))
        with self.engine.connect() as connection:  # connected before the clock starts
            connection.execute(sa.text("SELECT 1"))

    def options(self, name: str) -> Any:
        return {"queue_name": self.tasks.DBOS_QUEUE, "workflow_name": name}

    def submit(self, name: str, *args: Any) -> Any:
        return self.client.enqueue(self.options(name), *args)

    def submit_bulk(self, count: int) -> list[Any]:
        options = self.options("stamp")
        with self.engine.begin() as transaction:
            return [self.client.enqueue_in_transaction(transaction, options, time.time()) for _ in range(count)]

    def ready(self, handle: Any) -> bool:
        return handle.get_status().status not in ("ENQUEUED", "PENDING", "DELAYED", "SUSPENDED")

    def wait(self, handle: Any, timeout: float = 300) -> Any:
        # get_result has no timeout; run_all.py stops a system that hangs.
        return handle.get_result(polling_interval_sec=self.poll)


def make_client(system: str, env: dict[str, str], args: argparse.Namespace) -> Client:
    os.environ.update({k: v for k, v in env.items() if k.startswith("BENCH_")})
    import bench_tasks

    kinds = {"rustvello": RustvelloClient, "celery": CeleryClient, "dbos": DbosClient}
    return kinds[system.split("-")[0]](bench_tasks, args)


def pct(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))]


def summary_ms(values: list[float]) -> dict[str, float]:
    ms = [v * 1000 for v in values]
    return {
        "p50": round(pct(ms, 0.50), 1),
        "p95": round(pct(ms, 0.95), 1),
        "p99": round(pct(ms, 0.99), 1),
        "max": round(max(ms), 1),
        "mean": round(statistics.fmean(ms), 1),
    }


def warm_up(client: Client) -> None:
    for _ in range(SLOTS * 2):
        client.wait(client.submit_stamp()[1], timeout=120)


def phase_latency(client: Client, rate: float, count: int) -> dict[str, Any]:
    """One task in flight at a time, at most ``rate`` per second, at moments unrelated to the workers' polls."""
    interval = 1.0 / rate
    pause = random.Random(1)  # the same pauses in every run
    e2e: list[float] = []
    executed: list[float] = []
    start = time.time()
    for i in range(count):
        delay = max(0.0, start + i * interval - time.time()) + pause.uniform(0, client.worker_poll_s)
        if delay > 0:
            time.sleep(delay)
        sent, handle = client.submit_stamp()
        done = float(client.wait(handle))
        e2e.append(time.time() - sent)
        executed.append(done - sent)
    return {
        "tasks": count,
        "max_rate_per_s": rate,
        "random_pause_up_to_ms": round(client.worker_poll_s * 1000),
        "end_to_end_ms": summary_ms(e2e),
        "submit_to_executed_ms": summary_ms(executed),
    }


def tree(proc: subprocess.Popen[bytes]) -> list[psutil.Process]:
    try:
        root = psutil.Process(proc.pid)
        return [root, *root.children(recursive=True)]
    except psutil.NoSuchProcess:
        return []


def cpu_seconds(procs: list[psutil.Process]) -> float:
    total = 0.0
    for p in procs:
        try:
            t = p.cpu_times()
            total += t.user + t.system
        except psutil.NoSuchProcess:
            pass
    return total


def rss_mb(procs: list[psutil.Process]) -> float:
    total = 0
    for p in procs:
        try:
            total += p.memory_info().rss
        except psutil.NoSuchProcess:
            pass
    return total / 1e6


def pss_mb(procs: list[psutil.Process]) -> float | None:
    """Memory with shared pages split between the processes that share them (Linux only).

    RSS counts a page shared by a parent and its forked children once per process,
    which overstates a pre-forking worker such as Celery's.
    """
    if not sys.platform.startswith("linux"):
        return None
    total = 0
    for p in procs:
        try:
            total += p.memory_full_info().pss
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    return round(total / 1e6, 1)


def phase_throughput(
    client: Client, worker: subprocess.Popen[bytes], count: int, containers: list[str], *, bulk: bool = False
) -> dict[str, Any]:
    """Submit ``count`` tasks at once; completion rate from the tasks' own finish stamps.

    One submit call per task, or with ``bulk`` the system's own call for many tasks.
    """
    procs = tree(worker)
    cpu_before = cpu_seconds(procs)
    storage_before = {name: container_cpu_s(name) for name in containers}
    peak_rss = rss_mb(procs)
    sampling = True

    def sample() -> None:
        nonlocal peak_rss
        while sampling:
            peak_rss = max(peak_rss, rss_mb(tree(worker)))
            time.sleep(0.2)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    client_before = cpu_seconds([psutil.Process()])
    start = time.time()
    handles = client.submit_bulk(count) if bulk else [client.submit_stamp()[1] for _ in range(count)]
    submitted = time.time()
    finished = [float(client.wait(handle, timeout=600)) for handle in handles]
    read_back = time.time()
    sampling = False
    sampler.join()
    return {
        "call": client.bulk_call if bulk else "one call per task",
        "tasks": count,
        "submit_per_s": round(count / (submitted - start), 1),
        "completed_per_s": round(count / (max(finished) - start), 1),
        "all_results_read_s": round(read_back - start, 2),
        "worker_cpu_s": round(cpu_seconds(tree(worker)) - cpu_before, 2),
        "client_cpu_s": round(cpu_seconds([psutil.Process()]) - client_before, 2),
        "worker_peak_rss_mb": round(peak_rss, 1),
        "worker_pss_mb": pss_mb(tree(worker)),
        "storage_cpu_s": {name: round(container_cpu_s(name) - storage_before[name], 2) for name in containers},
        "storage_memory": {name: container_memory(name) for name in containers},
    }


def phase_idle(worker: subprocess.Popen[bytes], containers: list[str], seconds: float) -> dict[str, Any]:
    """CPU an idle worker and its storage use (polling costs something)."""
    cpu_before = cpu_seconds(tree(worker))
    storage_before = {name: container_cpu_s(name) for name in containers}
    time.sleep(seconds)
    return {
        "seconds": seconds,
        "worker_cpu_s": round(cpu_seconds(tree(worker)) - cpu_before, 2),
        "storage_cpu_s": {name: round(container_cpu_s(name) - storage_before[name], 2) for name in containers},
    }


def phase_recovery(
    client: Client, system: str, env: dict[str, str], log: Path, workdir: Path, trials: int
) -> tuple[dict[str, Any], subprocess.Popen[bytes]]:
    times: list[float] = []
    executions: list[int] = []
    worker = start_worker(system, env, log)
    warm_up(client)
    for trial in range(trials):
        marker = workdir / f"slow-{trial}.log"
        handle = client.submit("slow", 2.0, str(marker))
        deadline = time.time() + 120
        while not marker.exists() or not marker.read_text().strip():
            if time.time() > deadline:
                raise TimeoutError("slow task never started")
            time.sleep(0.01)
        time.sleep(0.3)  # well inside the 2 s body
        kill_worker(worker)
        killed = time.time()
        worker = start_worker(system, env, log)
        while not client.ready(handle):
            if time.time() - killed > 600:
                raise TimeoutError("task never recovered")
            time.sleep(0.01)
        times.append(time.time() - killed)
        client.wait(handle)
        executions.append(len(marker.read_text().splitlines()))
    return {
        "trials": trials,
        "kill_to_result_s": [round(t, 2) for t in times],
        "median_s": round(statistics.median(times), 2),
        "body_executions": executions,
    }, worker


CONTAINERS = {
    "rustvello-sqlite": [],
    "rustvello-postgres": ["rvbench-postgres"],
    "rustvello-redis": ["rvbench-redis"],
    "rustvello-mongo": ["rvbench-mongo"],
    "rustvello-rabbitmq": ["rvbench-rabbitmq", "rvbench-mongo"],
    "celery-redis": ["rvbench-redis"],
    "celery-rabbitmq": ["rvbench-rabbitmq", "rvbench-postgres"],
    "dbos-postgres": ["rvbench-postgres"],
}


def container_cpu_s(name: str) -> float:
    """CPU seconds the container used so far (cgroup v2 ``usage_usec``, or cgroup v1 nanoseconds)."""
    script = "cat /sys/fs/cgroup/cpu.stat 2>/dev/null; cat /sys/fs/cgroup/cpuacct/cpuacct.usage 2>/dev/null; true"
    out = subprocess.run(
        ["docker", "exec", name, "sh", "-c", script], capture_output=True, text=True, check=True
    ).stdout
    for line in out.splitlines():
        if line.startswith("usage_usec"):
            return int(line.split()[1]) / 1e6
        if line.strip().isdigit():
            return int(line) / 1e9
    raise RuntimeError(f"no CPU accounting found in container {name}")


def container_memory(name: str) -> str:
    return subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", name],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def label(system: str, args: argparse.Namespace) -> str:
    """The system with the settings that differ between its runs; summarize.py groups by it."""
    if system.startswith("rustvello"):
        return f"{system} (idle_sleep_ms={args.idle_sleep_ms})"
    if system.startswith("dbos"):
        return f"{system} (poll_ms={args.dbos_poll_ms}, slots={args.dbos_slots or 'no limit'})"
    return system


def run_system(system: str, args: argparse.Namespace) -> dict[str, Any]:
    base = Path(args.workdir) if args.workdir else WORK
    base.mkdir(parents=True, exist_ok=True)
    if (kind := bench_machine.file_system(base)) in bench_machine.RAM_FILE_SYSTEMS:
        raise RuntimeError(f"{base} is on {kind}, which is memory: SQLite would never write to a disk")
    workdir = Path(tempfile.mkdtemp(prefix=f"{system}-", dir=base))
    log = workdir / "worker.log"
    try:
        reset_storage(system)
        env = system_env(system, workdir, args)
        client = make_client(system, env, args)
        worker = start_worker(system, env, log)
        started = time.time()
        warm_up(client)
        result: dict[str, Any] = {"system": label(system, args), "worker_ready_s": round(time.time() - started, 2)}
        print(f"[{system}] latency ...", flush=True)
        result["latency"] = phase_latency(client, args.rate, args.latency_tasks)
        print(f"[{system}] throughput ...", flush=True)
        result["throughput"] = phase_throughput(client, worker, args.burst_tasks, CONTAINERS[system])
        if client.bulk_call:
            print(f"[{system}] bulk throughput ...", flush=True)
            result["bulk"] = phase_throughput(client, worker, args.burst_tasks, CONTAINERS[system], bulk=True)
        print(f"[{system}] idle ...", flush=True)
        result["idle"] = phase_idle(worker, CONTAINERS[system], seconds=10)
        kill_worker(worker)
        print(f"[{system}] recovery ...", flush=True)
        result["recovery"], worker = phase_recovery(client, system, env, log, workdir, args.recovery_trials)
        kill_worker(worker)
        if system in NOTES:
            result["notes"] = NOTES[system]
        print(json.dumps(result, indent=2), flush=True)
        return result
    except BaseException:
        if log.exists():
            tail = log.read_text(errors="replace").splitlines()[-40:]
            print(f"[{system}] end of the worker's log:", *tail, sep="\n", file=sys.stderr, flush=True)
        raise
    finally:
        for proc in STARTED:  # never leave a worker behind, even after a failure
            kill_worker(proc)
        if args.keep_workdir:
            print(f"[{system}] kept {workdir}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)
            if not args.workdir and not any(WORK.iterdir()):
                WORK.rmdir()


def versions() -> dict[str, str]:
    from importlib.metadata import PackageNotFoundError, version

    found = {}
    for name in ("rustvello", "celery", "dbos", "kombu", "redis", "SQLAlchemy", "psycopg", "psutil"):
        try:
            found[name] = version(name)
        except PackageNotFoundError:
            pass
    return found


def markdown(report: dict[str, Any]) -> str:
    rows = [
        "| System | e2e p50 / p95 / p99 (ms) | executed p50 / p99 (ms) | burst tasks/s | bulk burst tasks/s | burst CPU s client + worker + storage | idle CPU s per 10 s worker + storage | worker peak RSS MB | recovery median (s) | body runs per recovered task |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in report["results"]:
        e2e = r["latency"]["end_to_end_ms"]
        ex = r["latency"]["submit_to_executed_ms"]
        tp = r["throughput"]
        rec = r["recovery"]
        rows.append(
            f"| {r['system']} | {e2e['p50']} / {e2e['p95']} / {e2e['p99']} | {ex['p50']} / {ex['p99']} | "
            f"{tp['completed_per_s']} | {r['bulk']['completed_per_s'] if 'bulk' in r else 'n/a'} | "
            f"{tp['client_cpu_s']} + {tp['worker_cpu_s']} + "
            f"{sum(tp['storage_cpu_s'].values()):.2f} | "
            f"{r['idle']['worker_cpu_s']} + {sum(r['idle']['storage_cpu_s'].values()):.2f} | "
            f"{tp['worker_peak_rss_mb']} | "
            f"{rec['median_s']} ({', '.join(map(str, rec['kill_to_result_s']))}) | {rec['body_executions']} |"
        )
    return "\n".join(rows) + "\n"


def add_measurement_options(parser: argparse.ArgumentParser) -> None:
    """Options that change what is measured; run_all.py has the same ones."""
    parser.add_argument("--rate", type=float, default=20.0, help="latency phase: tasks per second at most")
    parser.add_argument("--latency-tasks", type=int, default=200)
    parser.add_argument("--burst-tasks", type=int, default=300)
    parser.add_argument("--recovery-trials", type=int, default=3)
    parser.add_argument("--recover-after", type=int, default=5, help="dead-worker / visibility timeout (s)")
    parser.add_argument("--poll-ms", type=float, default=5.0, help="client result polling interval")


MEASUREMENT_OPTIONS = ["rate", "latency_tasks", "burst_tasks", "recovery_trials", "recover_after", "poll_ms"]


def cell_command(python: str, system: str, target: Path, settings: dict[str, Any], *extra: str) -> list[str]:
    """The command that measures one system in its own interpreter and writes ``target``."""
    options = [part for key, value in settings.items() for part in (f"--{key.replace('_', '-')}", str(value))]
    return [python, str(HERE / "run.py"), "--systems", system, "--one", str(target), *options, *extra]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--systems", nargs="+", choices=SYSTEMS, default=SYSTEMS)
    add_measurement_options(parser)
    parser.add_argument("--idle-sleep-ms", type=int, default=50, help="Rustvello worker poll sleep (default 50)")
    parser.add_argument("--dbos-poll-ms", type=int, default=1000, help="DBOS queue polling interval (default 1000)")
    parser.add_argument("--dbos-slots", type=int, default=SLOTS, help="DBOS worker_concurrency, 0 = no limit")
    parser.add_argument("--keep-workdir", action="store_true")
    parser.add_argument("--workdir", help=argparse.SUPPRESS)  # internal: where the working files go
    parser.add_argument("--one", help=argparse.SUPPRESS)  # internal: one system, JSON to this file
    parser.add_argument("--versions", action="store_true", help=argparse.SUPPRESS)  # internal
    args = parser.parse_args()

    if args.versions:
        print(json.dumps(versions()))
        return 0
    if args.one:
        # Each system runs in its own interpreter, so client libraries never mix.
        result = run_system(args.systems[0], args)
        Path(args.one).write_text(json.dumps(result))
        return 0

    names = [*MEASUREMENT_OPTIONS, "idle_sleep_ms", "dbos_poll_ms", "dbos_slots"]
    settings = {name: getattr(args, name) for name in names}
    report: dict[str, Any] = {
        "started": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "command": " ".join(["benchmarks/run.py", *sys.argv[1:]]),
        "settings": settings,
        "machine": bench_machine.machine(),
        "versions": versions(),
        "results": [],
    }
    for system in args.systems:
        with tempfile.TemporaryDirectory() as scratch:
            target = Path(scratch) / "result.json"
            extra = ["--keep-workdir"] if args.keep_workdir else []
            subprocess.run(cell_command(sys.executable, system, target, settings, *extra), check=True)
            report["results"].append(json.loads(target.read_text()))
    report["machine"]["load_average_at_end"] = bench_machine.load_average()

    out = HERE / "results"
    out.mkdir(exist_ok=True)
    stem = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    (out / f"{stem}.json").write_text(json.dumps(report, indent=2) + "\n")
    (out / f"{stem}.md").write_text(markdown(report))
    print(markdown(report))
    print(f"wrote {out / (stem + '.json')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
