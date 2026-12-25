"""The Python examples of ``docs/testing.md`` run as they are written."""

import re
from pathlib import Path

from rustvello import App

_PAGE = Path(__file__).resolve().parents[2] / "docs" / "testing.md"


def test_the_example_test_passes() -> None:
    (code,) = re.findall(r"^```python\n(.*?)^```", _PAGE.read_text(encoding="utf-8"), re.S | re.M)
    names: dict = {"__name__": "shop"}
    exec(compile(code, str(_PAGE), "exec"), names)  # noqa: S102
    names["test_checkout"]()


def test_every_mock_in_the_table_is_accepted() -> None:
    app = App("table", dev_mode_force_sync=True)

    @app.task
    def price(sku: str) -> int:
        raise NotImplementedError

    mocks = re.findall(r"`(app\.mock\((?!&).*?\))`", _PAGE.read_text(encoding="utf-8"))
    assert len(mocks) == 4
    for mock in mocks:
        with eval(mock, {"app": app, "price": price}) as calls:  # noqa: S307
            app.send_task("rust::shop.price", {"sku": "a"}) if "rust::" in mock else price("a")
        assert calls == [{"sku": "a"}]
