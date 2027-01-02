"""Choose what CI runs, from the event and the files that a pull request changes.

- Main CI (Linux) tests every Python version.
- Mac tests: those machines are scarce. A pull request gets the newest Python version,
  main the oldest and the newest.
- A pull request that changes only text runs no tests but those that read the
  documentation, on one Python version and not on macOS.
- The release gate: a pull request runs the jobs that its files ask for
  (``GATE_JOBS_BY_PATH``), a night the long random tests, Monday night and a manual run
  everything, and longer fuzzing.
"""

from __future__ import annotations

import argparse
import json

from pathlib import Path

from python_compatibility import supported_versions

LISTED_FILES_LIMIT = 3000
"""GitHub lists no more files of a pull request than this."""

SERVERS = ["postgres", "mongodb", "redis", "rabbitmq"]
"""The jobs of the backends that need a server."""

GATE = ["rust", "compile-fail", *SERVERS, "celler-long"]
"""All jobs of ``release-gate.yml``."""

NIGHTLY = ["celler-long"]
MONDAY = 1

ALL_SERVERS_PATHS = [
    ".github/actions/choose-jobs/",
    ".github/workflows/backend-and-stress.yml",
    ".github/workflows/release-gate.yml",
    "Cargo.toml",
    "Makefile",
    "crates/rustvello-core/",
    "crates/rustvello-proto/",
    "crates/rustvello-test-suite/",
    "crates/rustvello/Cargo.toml",
    "crates/rustvello/src/",
    "crates/rustvello/tests/kills/",
    "crates/rustvello/tests/stores/",
    "scripts/ci_matrix.py",
]
GATE_JOBS_BY_PATH = {
    **dict.fromkeys(ALL_SERVERS_PATHS, SERVERS),
    "crates/rustvello-postgres/": ["postgres"],
    "crates/rustvello-mongo/": ["mongodb"],
    "crates/rustvello-mongo3/": ["mongodb"],
    "crates/rustvello-redis/": ["redis"],
    # The process kills with RabbitMQ as the queue run beside MongoDB.
    "crates/rustvello-rabbitmq/": ["rabbitmq", "mongodb"],
    # What the compiler says about a wrong task macro. The second file names the types
    # that the macros use.
    "crates/rustvello-macros/": ["compile-fail"],
    "crates/rustvello/src/lib.rs": ["compile-fail"],
    "Cargo.lock": [*SERVERS, "compile-fail"],
    "rust-toolchain.toml": [*SERVERS, "compile-fail"],
}
"""The gate jobs that a changed file asks for, by the beginning of its path.

SQLite and Celler are not here: Main CI runs their process kills for every pull request.
"""


def is_known(changed: list[str]) -> bool:
    """Return whether this is the whole list: not empty, and not cut off."""
    return 0 < len(changed) < LISTED_FILES_LIMIT


def is_text(path: str) -> bool:
    """Return whether only the tests that read documents can notice a change of it."""
    # A Rust test holds this page against the code.
    if path == "docs/guarantees.md":
        return False
    return path.endswith(".md") or path.startswith("docs/")


def is_text_only(changed: list[str]) -> bool:
    """Return whether every changed file is documentation; an unknown list is not."""
    return is_known(changed) and all(is_text(path) for path in changed)


def is_full_run(event: str, weekday: int) -> bool:
    """Return whether everything is tested: not in most nights or for a pull request."""
    return event != "pull_request" and (event != "schedule" or weekday == MONDAY)


def gate_jobs(event: str, changed: list[str], weekday: int = 0) -> list[str]:
    """Return the jobs of the release gate that ``backend-and-stress.yml`` runs."""
    if event != "pull_request":
        return GATE if is_full_run(event, weekday) else NIGHTLY
    if not is_known(changed):
        return ["compile-fail", *SERVERS]
    asked = {
        job
        for path in changed
        if not is_text(path)
        for start, jobs in GATE_JOBS_BY_PATH.items()
        if path.startswith(start)
        for job in jobs
    }
    return [job for job in GATE if job in asked]


def outputs(
    versions: list[str], *, event: str, changed: list[str], weekday: int = 0
) -> dict[str, str]:
    """Return the outputs of the job that chooses, lists as JSON.

    ``changed`` is the files of a pull request; empty when unknown, or for other events.
    """
    oldest, newest = versions[0], versions[-1]
    text_only = is_text_only(changed)
    if text_only:
        linux, macos = [oldest], []
    elif event == "pull_request":
        linux, macos = versions, [newest]
    else:
        linux, macos = versions, list(dict.fromkeys([oldest, newest]))
    return {
        "text_only": json.dumps(text_only),
        "linux": json.dumps(linux),
        "macos": json.dumps(macos),
        "gate": json.dumps(gate_jobs(event, changed, weekday)),
        "fuzz": json.dumps(is_full_run(event, weekday)),
    }


def main() -> None:
    """Print the job outputs, one ``name=value`` per line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", required=True, help="the event that started the run")
    parser.add_argument("--changed", type=Path, help="file with one path per line")
    parser.add_argument("--weekday", type=int, default=0, help="1 is Monday")
    args = parser.parse_args()
    changed: list[str] = []
    if args.changed and args.changed.exists():
        changed = args.changed.read_text(encoding="utf-8").splitlines()
    chosen = outputs(
        supported_versions(), event=args.event, changed=changed, weekday=args.weekday
    )
    for name, value in chosen.items():
        print(f"{name}={value}")


if __name__ == "__main__":
    main()
