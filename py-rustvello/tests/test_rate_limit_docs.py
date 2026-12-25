"""The Python examples of ``docs/rate-limits.md`` run as they are written."""

import re
import time
from pathlib import Path

import pytest

from rustvello import App

_PAGE = Path(__file__).resolve().parents[2] / "docs" / "rate-limits.md"
_BLOCK = re.compile(r"^```python\n(.*?)^```", re.S | re.M)


def _examples() -> list[str]:
    return _BLOCK.findall(_PAGE.read_text(encoding="utf-8"))


def _example(part: str) -> str:
    """The one example that contains ``part``."""
    (example,) = [code for code in _examples() if part in code]
    return example


def _run(code: str, app: App | None = None) -> dict:
    names = {"__name__": "__main__", "app": app}
    exec(compile(code, str(_PAGE), "exec"), names)  # noqa: S102
    return names


@pytest.fixture
def app(tmp_path: Path) -> App:
    return App(app_id="rate-docs", backend="sqlite", db_path=str(tmp_path / "docs.db"))


def test_the_first_example_starts_one_run_per_second(tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.chdir(tmp_path)  # it writes ./tasks.db
    began = time.monotonic()
    _run(_example("def send_email"))
    assert time.monotonic() - began >= 1.9
    assert "sent to user2@example.org" in capsys.readouterr().out


def test_every_other_example_is_accepted(app: App) -> None:
    others = [code for code in _examples() if "App(" not in code]
    assert len(others) >= 4
    for code in others:
        _run(code, app)


def test_each_customer_has_a_line_of_its_own(app: App, capsys) -> None:
    sync_orders = _run(_example("def sync_orders"), app)["sync_orders"]
    for customer, runs in ((42, 3), (7, 1)):
        for page in range(runs):
            sync_orders(customer_id=customer, page=page)
    _run(_example("app.rate_limits()"), app)
    longest, other = capsys.readouterr().out.splitlines()
    assert "42" in longest
    assert " 10/m 3 " in longest
    assert "7" in other
    assert " 10/m 1 " in other
