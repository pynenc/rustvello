"""Replace a task in a test: :meth:`rustvello.App.mock`.

::

    with app.mock(fetch_price, returns=42) as calls:
        assert checkout("sku-1") == 42
    assert calls == [{"sku": "sku-1"}]

The task can be written in any language. Calling it gives a run that has ended, so
``result()``, ``then``, ``when_all`` and ``wait_results`` work on it as with a worker.
"""

from __future__ import annotations

import dataclasses
import inspect
import json
from collections.abc import Callable
from types import TracebackType
from typing import TYPE_CHECKING, Any

from rustvello.rustvello import InvocationId, InvocationStatus

if TYPE_CHECKING:
    from rustvello.app import App, ForeignTaskHandle, Invocation, TaskHandle

__all__ = ["FinishedRun", "TaskMock"]

_NOT_GIVEN: Any = object()


@dataclasses.dataclass(frozen=True)
class FinishedRun:
    """How a run of synchronous dev mode ended; no backend knows about it."""

    task: str
    """``module.name``"""
    result: Any = None
    error: tuple[str, str] | None = None
    """Error type and message of a run that failed."""

    @property
    def status(self) -> InvocationStatus:
        return InvocationStatus.success() if self.error is None else InvocationStatus.failed()

    def outcome(self) -> Any:
        """The result; raises what a failed run raises when a worker ran it."""
        if self.error is not None:
            raise RuntimeError(f"Task failed: {self.error[0]}: {self.error[1]}")
        return self.result


class TaskMock:
    """The context manager that :meth:`rustvello.App.mock` returns."""

    def __init__(
        self,
        app: App,
        task: TaskHandle | ForeignTaskHandle | str,
        function: Callable[..., Any] | None,
        returns: Any,
        raises: BaseException | type[BaseException] | None,
    ) -> None:
        from rustvello.app import ForeignTaskHandle, TaskHandle, _split_task_name

        if [function is not None, returns is not _NOT_GIVEN, raises is not None].count(True) != 1:
            raise TypeError("mock() needs one of: returns=..., raises=..., or a function to call in place of the task")
        if isinstance(task, str):
            language, module, name = _split_task_name(task)
        elif isinstance(task, (TaskHandle, ForeignTaskHandle)):
            if task._app is not app:
                raise ValueError(f"{task.__name__} is a task of another app: call mock() on that app")
            language, module, name = task._language, task._module, task._name
        else:
            raise TypeError(f"mock() needs a task or its name, not {type(task).__name__}")
        if returns is not _NOT_GIVEN:
            json.dumps(returns)  # a result that no worker could store is an error here, not later
        self._app = app
        self._key = f"{language}::{module}.{name}"
        self._name = f"{module}.{name}"
        self._function = function
        self._returns = returns
        self._raises = raises
        self._calls: list[dict[str, Any]] = []
        self._replaced: list[TaskMock | None] = []

    def __enter__(self) -> list[dict[str, Any]]:
        """Start; gives the list of calls, each a dict of all arguments by name."""
        if not self._app._dev_mode_force_sync:
            raise RuntimeError(
                "app.mock() works in synchronous dev mode only: set RUSTVELLO__DEV_MODE_FORCE_SYNC=true "
                "for the tests, or App(dev_mode_force_sync=True)"
            )
        self._replaced.append(self._app._mocks.get(self._key))
        self._app._mocks[self._key] = self
        return self._calls

    def __exit__(
        self, kind: type[BaseException] | None, error: BaseException | None, traceback: TracebackType | None
    ) -> None:
        replaced = self._replaced.pop()
        if replaced is None:
            del self._app._mocks[self._key]
        else:
            self._app._mocks[self._key] = replaced

    def run(self, serialized: dict[str, str], invocation_id: InvocationId | None = None) -> Invocation:
        """One call of the mocked task. Arguments and result pass through JSON, as with a worker."""
        from rustvello.app import Invocation

        self._calls.append({name: json.loads(value) for name, value in serialized.items()})
        arguments = {name: json.loads(value) for name, value in serialized.items()}
        if self._function is not None:
            # A replacement that does not take the task's arguments is a mistake in the test.
            inspect.signature(self._function).bind(**arguments)
        try:
            result = self._call(arguments)
        except Exception as error:  # noqa: BLE001 - whatever the task raises fails its run
            finished = FinishedRun(self._name, error=(type(error).__name__, str(error)))
        else:
            finished = FinishedRun(self._name, result=json.loads(json.dumps(result)))
        return Invocation(self._app, invocation_id or InvocationId(), finished=finished)

    def _call(self, arguments: dict[str, Any]) -> Any:
        from rustvello.app import _call_task_function

        if self._raises is not None:
            raise self._raises
        if self._function is None:
            return self._returns
        return _call_task_function(self._function, arguments)
