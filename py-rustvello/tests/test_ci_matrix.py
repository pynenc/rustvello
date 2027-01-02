"""Which CI jobs run for a change, and which ask for a macOS machine: those are scarce."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
WORKFLOWS = ROOT / ".github" / "workflows"
VERSIONS = ["3.12", "3.13", "3.14"]
SERVERS = ["postgres", "mongodb", "redis", "rabbitmq"]

Chosen = Callable[..., dict[str, object]]


@pytest.fixture
def ci_matrix(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.syspath_prepend(str(SCRIPTS))
    sys.modules.pop("ci_matrix", None)
    import ci_matrix

    return ci_matrix


@pytest.fixture
def chosen(ci_matrix: ModuleType) -> Chosen:
    def choose(changed: list[str], event: str = "pull_request", weekday: int = 0) -> dict[str, object]:
        found = ci_matrix.outputs(VERSIONS, event=event, changed=changed, weekday=weekday)
        return {name: json.loads(value) for name, value in found.items()}

    return choose


def test_text_only_pull_request(chosen: Chosen) -> None:
    changed = ["README.md", "docs/index.md", "docs/_static/examples/approval.py", "crates/rustvello-core/README.md"]
    assert chosen(changed) == {"text_only": True, "linux": ["3.12"], "macos": [], "gate": [], "fuzz": False}


@pytest.mark.parametrize(
    "changed",
    [
        ["README.md", "py-rustvello/rustvello/app.py"],
        ["docs/guide.md", "crates/moved.rs"],  # a renamed file is listed under both names
        ["docs/guarantees.md"],  # a Rust test holds it against the code
        ["documents/x.txt"],
        [],  # the list could not be read
        ["docs/x.md"] * 3000,  # the list is cut off
    ],
)
def test_any_other_pull_request_runs_the_tests(chosen: Chosen, changed: list[str]) -> None:
    found = chosen(changed)
    assert found["text_only"] is False
    assert found["linux"] == VERSIONS
    assert found["macos"] == ["3.14"]


def test_main_runs_the_oldest_and_newest_python_on_macos(chosen: Chosen) -> None:
    found = chosen([], event="push")
    assert (found["text_only"], found["linux"], found["macos"]) == (False, VERSIONS, ["3.12", "3.14"])


@pytest.mark.parametrize(
    ("changed", "jobs"),
    [
        (["crates/rustvello-postgres/src/broker.rs"], ["postgres"]),
        (["crates/rustvello-mongo/src/broker.rs"], ["mongodb"]),
        (["crates/rustvello-mongo3/src/broker.rs"], ["mongodb"]),
        (["crates/rustvello-redis/tests/suite.rs", "docs/index.md"], ["redis"]),
        (["crates/rustvello-rabbitmq/src/broker.rs"], ["mongodb", "rabbitmq"]),
        (["crates/rustvello-core/src/broker.rs"], SERVERS),
        (["crates/rustvello-test-suite/src/broker.rs"], SERVERS),
        (["crates/rustvello/src/runner/waiting.rs"], SERVERS),
        (["crates/rustvello/tests/kills/step_kill.rs"], SERVERS),
        (["crates/rustvello-macros/src/lib.rs"], ["compile-fail"]),
        (["Cargo.lock"], ["compile-fail", *SERVERS]),
        (["rust-toolchain.toml"], ["compile-fail", *SERVERS]),
        # Main CI runs everything of these, process kills included.
        (["crates/rustvello-sqlite/src/db.rs", "crates/rustvello-celler/src/lib.rs"], []),
        (["py-rustvello/rustvello/app.py", "crates/rustvello-postgres/README.md"], []),
        ([], ["compile-fail", *SERVERS]),
        (["docs/x.md"] * 3000, ["compile-fail", *SERVERS]),
    ],
)
def test_gate_jobs_of_a_pull_request(chosen: Chosen, changed: list[str], jobs: list[str]) -> None:
    assert chosen(changed)["gate"] == jobs


def test_gate_jobs_of_the_other_events(ci_matrix: ModuleType, chosen: Chosen) -> None:
    night = chosen([], event="schedule", weekday=2)
    assert (night["gate"], night["fuzz"]) == (["celler-long"], False)
    for event, weekday in [("schedule", 1), ("workflow_dispatch", 2)]:
        everything = chosen([], event=event, weekday=weekday)
        assert (everything["gate"], everything["fuzz"]) == (ci_matrix.GATE, True)


def test_a_release_runs_every_gate_job(ci_matrix: ModuleType) -> None:
    text = (WORKFLOWS / "release-gate.yml").read_text(encoding="utf-8")
    default = re.search(r"default: '(\[.*\])'", text)
    assert default
    assert json.loads(default.group(1)) == ci_matrix.GATE
    assert sorted(re.findall(r"contains\(fromJSON\(inputs\.jobs\), '([a-z-]+)'\)", text)) == sorted(ci_matrix.GATE)


def test_the_paths_of_the_gate_exist(ci_matrix: ModuleType) -> None:
    """A moved folder must not leave its tests without a job."""
    assert [path for path in ci_matrix.GATE_JOBS_BY_PATH if not (ROOT / path).exists()] == []


def test_every_backend_with_a_server_has_a_gate_job(ci_matrix: ModuleType) -> None:
    crates = [
        f"crates/{manifest.parent.name}/"
        for manifest in (ROOT / "crates").glob("*/Cargo.toml")
        if "testcontainers" in manifest.read_text(encoding="utf-8")
    ]
    assert len(crates) >= 5
    assert [crate for crate in crates if crate not in ci_matrix.GATE_JOBS_BY_PATH] == []


def test_the_make_targets_find_every_test_that_needs_a_server() -> None:
    """`make test-fault-…` finds them by name: with another name they would never run."""
    ignored = re.compile(r"#\[ignore[^\n]*\n(?:#\[[^\n]*\n)*(?:async )?fn (\w+)")
    names = [
        name
        for folder in ("kills", "stores")
        for source in (ROOT / "crates" / "rustvello" / "tests" / folder).glob("*.rs")
        for name in ignored.findall(source.read_text(encoding="utf-8"))
    ]
    assert len(names) >= 20
    assert [name for name in names if not name.startswith(("postgres_", "mongodb_", "redis_"))] == []


@pytest.mark.parametrize(
    ("arguments", "macos_wheels"),
    [
        ([], 2),  # a release or a manual run
        (["--no-release"], 0),
        (["--labels", "missing.txt"], 2),  # the labels could not be read
        (["--labels", "other.txt"], 0),
        (["--labels", "all.txt"], 2),
    ],
)
def test_macos_wheels(tmp_path: Path, arguments: list[str], macos_wheels: int) -> None:
    (tmp_path / "other.txt").write_text("bug\n")
    (tmp_path / "all.txt").write_text("bug\nall-wheels\n")
    printed = subprocess.run(
        [sys.executable, str(SCRIPTS / "ci_wheels.py"), *arguments],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    found = {name: json.loads(value) for name, value in (line.split("=", 1) for line in printed.splitlines())}
    systems = [wheel["os"] for wheel in found["wheels"] + found["optional_wheels"]]
    assert sum(system.startswith("macos") for system in systems) == macos_wheels
    assert len(systems) == 3 + macos_wheels  # two for Linux, one for Windows
