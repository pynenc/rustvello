"""A pull request that changes only text runs no macOS job; when in doubt it does."""

from __future__ import annotations

import json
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

    def versions(changed: list[str], *, pull_request: bool = True) -> list[str]:
        found = ci_matrix.outputs(VERSIONS, pull_request=pull_request, changed=changed)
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
        [],  # the list could not be read
        ["docs/x.md"] * 3000,  # the list is cut off
    ],
)
def test_anything_else_runs_on_macos(macos, changed: list[str]) -> None:
    assert macos(changed) == ["3.12", "3.14"]


def test_main_always_runs_everything(macos) -> None:
    assert macos(["README.md"], pull_request=False) == VERSIONS
