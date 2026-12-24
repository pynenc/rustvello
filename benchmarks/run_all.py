#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil==7.2.2"]
# ///
"""The complete benchmark, unattended: every system, every repetition, one command.

    uv run --script benchmarks/run_all.py

Needs Docker Engine 25 or later with Compose v2, and uv. No Rust toolchain and no
build: Rustvello is installed from PyPI into a temporary environment, like a user
would (``--rustvello-version``, default: the latest release).

1. checks the machine (Docker, disk, memory) and refuses to start when it is busy;
2. starts the services that the chosen systems need (Compose project ``rvbench``);
3. measures every system ``--repetitions`` times, waiting for a quiet machine
   before each one;
4. writes ``benchmarks/results/<stamp>-r<n>.json`` after each repetition and
   ``<stamp>-summary.md`` with the tables of docs/benchmarks.md;
5. removes the containers, their volumes, the processes and the temporary files:
   after a success, a failure, Ctrl-C or a termination signal. After a crash of this
   script itself (SIGKILL, power loss), run it with ``--cleanup``.

Exit code: 0 all measured, 1 something failed, 2 refused to start.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any

import psutil

import bench_machine
import run as harness
import summarize

HERE = harness.HERE
PROJECT = "rvbench"
PROJECT_LABEL = f"label=com.docker.compose.project={PROJECT}"
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", str(HERE / "docker-compose.yml")]
MARKER = "RVBENCH_RUN"  # in the environment of every process a run starts, so none is lost
CELL_TIMEOUT_S = 45 * 60
QUIET_WAIT_S = 4 * 3600  # how long one measurement waits for a quiet machine before it is skipped
MIN_FREE_DISK_GB = 5
MIN_FREE_MEMORY_GB = 3

# What is measured: a system and the settings that are not the same for all.
CELLS: list[tuple[str, list[str]]] = [
    ("rustvello-sqlite", ["--idle-sleep-ms", "50"]),
    ("rustvello-postgres", ["--idle-sleep-ms", "50"]),
    ("rustvello-redis", ["--idle-sleep-ms", "50"]),
    ("rustvello-mongo", ["--idle-sleep-ms", "50"]),
    ("rustvello-rabbitmq", ["--idle-sleep-ms", "50"]),
    ("celery-redis", []),
    ("celery-rabbitmq", []),
    ("dbos-postgres", ["--dbos-poll-ms", "1000"]),
    ("dbos-postgres", ["--dbos-poll-ms", "50"]),
    # The second table of the page: faster polling, and DBOS without a slot limit.
    ("rustvello-sqlite", ["--idle-sleep-ms", "5"]),
    ("rustvello-postgres", ["--idle-sleep-ms", "5"]),
    ("dbos-postgres", ["--dbos-poll-ms", "5"]),
    ("dbos-postgres", ["--dbos-poll-ms", "1000", "--dbos-slots", "0"]),
]


def cell_name(cell: tuple[str, list[str]]) -> str:
    return " ".join([cell[0], *cell[1]])


class Refused(Exception):
    """The run must not start; nothing was changed."""


def say(message: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {message}", flush=True)


def docker(*args: str) -> str:
    """Output of a docker command; raises when it fails."""
    done = subprocess.run(["docker", *args], capture_output=True, text=True, check=False, timeout=120)
    if done.returncode != 0:
        raise RuntimeError(f"docker {args[0]} failed: {done.stderr.strip()}")
    return done.stdout.strip()


# --- checks before anything is started -------------------------------------------------


def check_tools() -> None:
    for tool in ("docker", "uv"):
        if shutil.which(tool) is None:
            raise Refused(f"{tool} is not installed")
    try:
        subprocess.run([*COMPOSE, "config", "-q"], check=True, timeout=60)
    except subprocess.CalledProcessError as error:
        raise Refused("docker compose (v2) is missing or rejects docker-compose.yml") from error


def check_docker_server() -> None:
    try:
        engine = docker("version", "--format", "{{.Server.Version}}")
        existing = docker("ps", "-aq", "--filter", PROJECT_LABEL)
    except RuntimeError as error:
        raise Refused(f"the Docker daemon does not answer: {error}") from error
    major = re.match(r"\d+", engine)
    if major is None or int(major[0]) < 25:
        raise Refused(f"Docker Engine {engine} is too old: 25 or later is needed (health check start_interval)")
    if existing:
        raise Refused(
            f"containers of the project {PROJECT} already exist: another run is active, or one crashed.\n"
            "Remove them with: uv run --script benchmarks/run_all.py --cleanup"
        )


def check_space() -> None:
    kind = bench_machine.file_system(HERE)
    if kind in bench_machine.RAM_FILE_SYSTEMS:
        raise Refused(f"the checkout is on {kind}, which is memory: SQLite would never write to a disk")
    free_gb = shutil.disk_usage(HERE).free / 1e9
    if free_gb < MIN_FREE_DISK_GB:
        raise Refused(f"only {free_gb:.1f} GB of disk free, {MIN_FREE_DISK_GB} GB needed")
    memory_gb = psutil.virtual_memory().available / 1e9
    if memory_gb < MIN_FREE_MEMORY_GB:
        raise Refused(f"only {memory_gb:.1f} GB of memory available, {MIN_FREE_MEMORY_GB} GB needed")


def check_quiet(args: argparse.Namespace) -> None:
    now = bench_machine.reading()
    reasons = bench_machine.busy_reasons(now, args.max_busy_percent, check_load=True)
    if not reasons:
        say(f"the machine is quiet: CPU {now['cpu_busy_percent']}% busy, load {now['load_average'][0]}")
    elif args.allow_busy:
        say(f"WARNING: the machine is busy ({'; '.join(reasons)}); these numbers are not fit for publication")
    else:
        raise Refused(
            f"the machine is busy: {'; '.join(reasons)}.\n"
            "Stop the other work, or pass --allow-busy for a run whose numbers do not matter."
        )


def wait_until_quiet(args: argparse.Namespace, *, check_load: bool, limit_s: float) -> dict[str, Any]:
    """Wait for the machine to calm down; the last reading is stored with the result."""
    deadline = time.monotonic() + limit_s
    while True:
        now = bench_machine.reading(3.0)
        reasons = bench_machine.busy_reasons(now, args.max_busy_percent, check_load=check_load)
        if not reasons or args.allow_busy:
            return now
        if time.monotonic() > deadline:
            raise RuntimeError(f"the machine stayed busy for {limit_s:.0f} s: {'; '.join(reasons)}")
        time.sleep(5)


# --- setup ------------------------------------------------------------------------------


def install(work: Path, args: argparse.Namespace) -> Path:
    """A fresh environment with Rustvello from PyPI and the pinned clients of the others."""
    venv = work / "venv"
    python = venv / "bin" / "python"
    wanted = "rustvello" if args.rustvello_version == "latest" else f"rustvello=={args.rustvello_version}"
    # --no-config: the repository's own uv settings must not change what is installed.
    subprocess.run(["uv", "venv", "--no-config", "--python", args.python, str(venv)], check=True, timeout=900)
    subprocess.run(
        [
            "uv", "pip", "install", "--no-config", "--python", str(python), "--refresh-package", "rustvello",
            "--only-binary", "rustvello", "-r", str(HERE / "requirements.txt"), wanted,
        ],
        check=True,
        timeout=1800,
    )  # fmt: skip
    return python


def storage_facts(work: Path) -> dict[str, Any]:
    """Where each side writes and how long one fsync takes there, so the page can state it."""
    # O_DSYNC: every 8 KB write returns when it is on disk, as in PostgreSQL's log.
    probe = "/var/lib/postgresql/data/fsync-probe"
    script = f"dd if=/dev/zero of={probe} bs=8k count=200 oflag=dsync 2>&1; rm -f {probe}"
    seconds = re.search(r", ([\d.e-]+) s,", docker("exec", "rvbench-postgres", "sh", "-c", script))
    return {
        "sqlite_file_system": bench_machine.file_system(work),
        "sqlite_fsync_median_ms": bench_machine.fsync_ms(work),
        "container_storage_driver": docker("info", "--format", "{{.Driver}}"),
        "container_fsync_mean_ms": round(float(seconds[1]) / 200 * 1000, 3) if seconds else None,
    }


def needed_containers(cells: list[tuple[str, list[str]]]) -> list[str]:
    """The services of these systems. PostgreSQL always: the disk of the containers is measured there."""
    return sorted({"rvbench-postgres", *(name for system, _ in cells for name in harness.CONTAINERS[system])})


def start_containers(names: list[str]) -> dict[str, str]:
    services = [name.removeprefix("rvbench-") for name in names]
    subprocess.run([*COMPOSE, "up", "-d", "--wait", "--wait-timeout", "300", *services], check=True, timeout=1800)
    for name in names:
        harness.container_cpu_s(name)  # fails now rather than after the first system
    return {name: docker("inspect", "--format", "{{.Config.Image}} {{.Image}}", name) for name in names}


# --- cleanup ----------------------------------------------------------------------------


def kill_marked(run_id: str | None) -> int:
    """Kill the processes of one run (of every run when ``run_id`` is None), found by their environment."""
    killed = 0
    for process in psutil.process_iter():
        try:
            value = process.environ().get(MARKER)
            if process.pid != os.getpid() and value and run_id in (None, value):
                process.kill()
                killed += 1
        except (psutil.Error, OSError):
            continue  # gone, or another user's
    return killed


def remove_containers() -> list[str]:
    """Remove the project's containers, network and volumes; returns what is still there."""
    ids = docker("ps", "-aq", "--filter", PROJECT_LABEL).split()
    template = '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}'
    volumes = set(docker("inspect", "--format", template, *ids).split()) if ids else set()
    subprocess.run([*COMPOSE, "down", "-v", "--remove-orphans", "--timeout", "20"], check=False, timeout=300)
    left = [f"container {c}" for c in docker("ps", "-aq", "--filter", PROJECT_LABEL).split()]
    left += [f"network {n}" for n in docker("network", "ls", "-q", "--filter", PROJECT_LABEL).split()]
    left += [f"volume {v}" for v in volumes & set(docker("volume", "ls", "-q").split())]
    return left


def clean_up(run_id: str | None, work: Path) -> bool:
    """Remove everything a run started. Each part is tried even when another one fails."""
    problems = []
    if killed := kill_marked(run_id):
        say(f"killed {killed} leftover process(es)")
    try:
        problems += remove_containers()
    except Exception as error:  # noqa: BLE001 - report it and go on with the files
        problems.append(f"containers: {error}")
    shutil.rmtree(work, ignore_errors=True)
    if work.exists():
        problems.append(f"files in {work}")
    if harness.WORK.exists() and not any(harness.WORK.iterdir()):
        harness.WORK.rmdir()
    for problem in problems:
        say(f"NOT REMOVED: {problem}")
    if not problems:
        say("removed the containers, volumes, processes and temporary files of the run (images stay cached)")
    return not problems


def stop_on_signals() -> None:
    """Turn a termination into an exception, so the cleanup runs."""

    def stop(number: int, _frame: Any) -> None:
        raise SystemExit(128 + number)

    signal.signal(signal.SIGTERM, stop)
    if signal.getsignal(signal.SIGHUP) != signal.SIG_IGN:  # keep what nohup set
        signal.signal(signal.SIGHUP, stop)


def ignore_signals() -> None:
    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, signal.SIG_IGN)


# --- measuring --------------------------------------------------------------------------


def run_cell(
    python: Path, system: str, extra: list[str], settings: dict[str, Any], work: Path, run_id: str
) -> dict[str, Any]:
    target = work / "result.json"
    target.unlink(missing_ok=True)
    command = harness.cell_command(str(python), system, target, settings, "--workdir", str(work), *extra)
    env = {**os.environ, MARKER: run_id}
    process = subprocess.Popen(command, env=env, start_new_session=True)
    try:
        code = process.wait(timeout=CELL_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"no result after {CELL_TIMEOUT_S // 60} minutes") from None
    finally:
        kill_marked(run_id)  # its workers have their own process groups
        process.wait()
    if code != 0:
        raise RuntimeError(f"exit code {code}, see the output above")
    return dict(json.loads(target.read_text()))


def measure(args: argparse.Namespace, work: Path, run_id: str, cells: list[tuple[str, list[str]]]) -> int:
    say("installing Rustvello and the client libraries")
    python = install(work, args)
    child_env = {**os.environ, MARKER: run_id}
    versions = json.loads(
        subprocess.run(
            [str(python), str(HERE / "run.py"), "--versions"], check=True, capture_output=True, text=True, env=child_env
        ).stdout
    )
    say("versions: " + ", ".join(f"{name} {version}" for name, version in versions.items()))
    say("starting the containers")
    containers = needed_containers(cells)
    images = start_containers(containers)
    machine = {
        **bench_machine.machine(),
        "docker_engine": docker("version", "--format", "{{.Server.Version}}"),
        # A count, not names: other containers may be nobody's business.
        "other_running_containers": len(docker("ps", "-q").split()) - len(containers),
        **storage_facts(work),
    }
    # The interpreter that runs the systems, not the one that runs this script.
    machine["python"] = harness_python_version(python)
    settings = {name: getattr(args, name) for name in harness.MEASUREMENT_OPTIONS}
    say("waiting for the machine to settle after the installation")
    wait_until_quiet(args, check_load=True, limit_s=600)

    results = HERE / "results"
    results.mkdir(exist_ok=True)
    stem = run_id + ("-smoke" if args.smoke else "")
    written = []
    failed = 0
    for repetition in range(1, args.repetitions + 1):
        report: dict[str, Any] = {
            "started": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "command": " ".join(["benchmarks/run_all.py", *sys.argv[1:]]),
            "repetition": repetition,
            "settings": settings,
            "machine": {**machine, "load_average_at_start": bench_machine.load_average()},
            "versions": versions,
            "images": images,
            "results": [],
            "failures": [],
        }
        # Every second repetition runs backwards, so a slow drift of the machine does
        # not always hit the same systems.
        for number, (system, extra) in enumerate(cells if repetition % 2 else cells[::-1], start=1):
            name = cell_name((system, extra))
            say(f"repetition {repetition}/{args.repetitions}, {number}/{len(cells)}: {name}")
            try:
                before = wait_until_quiet(args, check_load=False, limit_s=QUIET_WAIT_S)
                started = time.monotonic()
                result = run_cell(python, system, extra, settings, work, run_id)
                result["before"] = before
                result["wall_s"] = round(time.monotonic() - started)
                report["results"].append(result)
                say(f"{name}: done in {result['wall_s']} s")
            except Exception as error:  # noqa: BLE001 - the other systems still count
                failed += 1
                say(f"FAILED {name}: {error}")
                report["failures"].append({"system": name, "error": type(error).__name__})
        report["machine"]["load_average_at_end"] = bench_machine.load_average()
        path = results / f"{stem}-r{repetition}.json"
        path.write_text(json.dumps(report, indent=2) + "\n")
        written.append(path)
        say(f"wrote benchmarks/results/{path.name}")
    summary = summarize.render(written)
    (results / f"{stem}-summary.md").write_text(summary)
    print(f"\n{summary}")
    say(f"wrote benchmarks/results/{stem}-summary.md")
    if failed:
        say(f"{failed} measurement(s) FAILED")
    return 1 if failed else 0


def harness_python_version(python: Path) -> str:
    command = [str(python), "-c", "import platform; print(platform.python_version())"]
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout.strip()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(__doc__ or "").split("\n\n")[0], epilog="Details: benchmarks/README.md"
    )
    parser.add_argument(
        "--rustvello-version", default="latest", help="version on PyPI, such as 0.15.0 (default: latest)"
    )
    parser.add_argument("--repetitions", type=int, default=5, help="times every system is measured (default 5)")
    parser.add_argument("--systems", nargs="+", choices=harness.SYSTEMS, default=harness.SYSTEMS)
    parser.add_argument(
        "--only", nargs="+", metavar="MEASUREMENT", help='only these, as --dry-run prints them ("celery-redis")'
    )
    parser.add_argument("--python", default="3.12", help="Python version for every system (default 3.12)")
    parser.add_argument("--max-busy-percent", type=float, default=10.0, help="CPU use that counts as busy (default 10)")
    parser.add_argument("--allow-busy", action="store_true", help="warn instead of refusing when the machine is busy")
    parser.add_argument("--smoke", action="store_true", help="a few tasks once, to check the setup; not for the page")
    parser.add_argument("--dry-run", action="store_true", help="check the machine and print the plan, start nothing")
    parser.add_argument("--cleanup", action="store_true", help="remove what a crashed run left behind, then stop")
    harness.add_measurement_options(parser)
    args = parser.parse_args()
    if unknown := set(args.only or []) - {cell_name(cell) for cell in CELLS}:
        parser.error(f"--only: unknown measurement {sorted(unknown)}")
    if args.repetitions < 1:
        parser.error("--repetitions must be 1 or more")
    if args.smoke:
        args.repetitions, args.latency_tasks, args.burst_tasks, args.recovery_trials = 1, 20, 40, 1
    return args


def main() -> int:
    args = parse_args()
    run_id = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    work = harness.WORK / run_id
    cells = [cell for cell in CELLS if cell[0] in args.systems and (not args.only or cell_name(cell) in args.only)]
    try:
        check_tools()
        if args.cleanup:
            return 0 if clean_up(None, harness.WORK) else 1
        if args.dry_run:
            print(
                f"Rustvello {args.rustvello_version} from PyPI, Python {args.python}, {args.repetitions} repetitions of:"
            )
            for system, extra in cells:
                print("  " + cell_name((system, extra)))
            print(json.dumps(bench_machine.machine() | {"file_system": bench_machine.file_system(HERE)}, indent=2))
        check_space()
        check_docker_server()
        check_quiet(args)
    except Refused as refusal:
        print(f"refused to start: {refusal}", file=sys.stderr)
        return 2
    if args.dry_run:
        return 0

    stop_on_signals()
    code = 1
    try:
        work.mkdir(parents=True)
        code = measure(args, work, run_id, cells)
    except KeyboardInterrupt:
        say("interrupted")
        code = 130
    except SystemExit as stop:
        say("terminated")
        code = int(stop.code or 1)
    except Exception:  # noqa: BLE001 - clean up, then report through the exit code
        traceback.print_exc()
    finally:
        ignore_signals()
        if not clean_up(run_id, work):
            code = code or 1
    return code


if __name__ == "__main__":
    sys.exit(main())
