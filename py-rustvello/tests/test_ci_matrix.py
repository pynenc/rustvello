"""Which CI jobs ask for a macOS machine: those are scarce."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
VERSIONS = ["3.12", "3.13", "3.14"]


@pytest.fixture
def macos(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.syspath_prepend(str(SCRIPTS))
    sys.modules.pop("ci_matrix", None)
    import ci_matrix

    def versions(changed: list[str]) -> list[str]:
        found = ci_matrix.outputs(VERSIONS, changed=changed)
        cells = json.loads(found["matrix"])["include"]
        assert [c["python-version"] for c in cells if c["os"] == ci_matrix.LINUX] == VERSIONS
        on_macos = [c["python-version"] for c in cells if c["os"] == ci_matrix.MACOS]
        assert (ci_matrix.MACOS in json.loads(found["systems"])) == bool(on_macos)
        return on_macos

    return versions


def test_text_only_pull_request(macos) -> None:
    assert macos(["README.md", "docs/index.md", "docs/_static/examples/approval.py"]) == []


@pytest.mark.parametrize(
    "changed",
    [
        ["README.md", "py-rustvello/rustvello/app.py"],
        ["docs/guide.md", "crates/moved.rs"],  # a renamed file is listed under both names
        ["documents/x.txt"],
        [],  # a push to main, or the list could not be read
        ["docs/x.md"] * 3000,  # the list is cut off
    ],
)
def test_anything_else_runs_on_macos(macos, changed: list[str]) -> None:
    assert macos(changed) == ["3.12", "3.14"]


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
