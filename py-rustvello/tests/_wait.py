"""Waits for a condition, instead of for a fixed time that a busy machine may need more of; and what a wait costs."""

import time
from collections.abc import Callable
from typing import Any


def wait_until(what: str, done: Callable[[], object], timeout: float = 60.0) -> None:
    """Return as soon as *done* gives something true; fail and name *what* after *timeout* seconds."""
    deadline = time.monotonic() + timeout
    while not done():
        assert time.monotonic() < deadline, f"not seen in {timeout:g}s: {what}"
        time.sleep(0.01)


class CountingEngine:
    """Passes every call on to the engine and counts it by name."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self.calls: dict[str, int] = {}

    def __getattr__(self, name: str) -> Any:
        self.calls[name] = self.calls.get(name, 0) + 1
        return getattr(self._engine, name)
