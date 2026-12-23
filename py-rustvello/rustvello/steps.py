"""Workflow root handle: deterministic values and saved steps."""

from __future__ import annotations

import contextvars
import dataclasses
import inspect
import json
from collections.abc import Callable, Coroutine, Iterator
from contextlib import contextmanager
from typing import Any

from rustvello.app import ForeignTaskHandle, Invocation, TaskHandle, _current_trace_carrier
from rustvello.rustvello import RustvelloError, WorkflowStepRun, WorkflowStepSlot
from rustvello.rustvello import WorkflowRoot as _NativeRoot
from rustvello.rustvello import workflow_root as _native_root

__all__ = ["CurrentStep", "WorkflowRoot", "current_step", "workflow_root"]


@dataclasses.dataclass(frozen=True)
class CurrentStep:
    """The workflow step whose function is running."""

    name: str
    key: str
    """The same text on every attempt: the idempotency key for the step's outside effect."""


_CURRENT_STEP: contextvars.ContextVar[CurrentStep | None] = contextvars.ContextVar("rustvello_step", default=None)


def current_step() -> CurrentStep:
    """The step running now; raises ``RustvelloError`` outside a step function."""
    step = _CURRENT_STEP.get()
    if step is None:
        raise RustvelloError("current_step() is only available inside a workflow step")
    return step


def workflow_root() -> WorkflowRoot:
    """The root handle of the running workflow.

    Raises ``RustvelloError`` outside the invocation that defines the workflow.
    """
    return WorkflowRoot(_native_root())


class WorkflowRoot:
    """Deterministic values and saved steps of the running workflow (see :func:`workflow_root`)."""

    def __init__(self, native: _NativeRoot) -> None:
        self._native = native

    def random(self) -> float:
        """Return the next deterministic random value in ``[0, 1)``."""
        self._require_outside_step()
        return self._native.random()

    def utc_now(self) -> str:
        """Return the next deterministic UTC timestamp as an RFC 3339 string."""
        self._require_outside_step()
        return self._native.utc_now()

    def uuid(self) -> str:
        """Return the next deterministic UUID string."""
        self._require_outside_step()
        return self._native.uuid()

    def step(self, name: str, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """Run ``fn(*args, **kwargs)`` as the step ``name`` and save its result.

        When the workflow body runs again (a retry, or its worker died), a saved
        step returns its result without calling ``fn``. The result and the
        arguments must be JSON serializable; the result comes back as JSON gives
        it (a tuple as a list), on the first run too. An exception is not saved: the
        next attempt runs the step again. A step killed between its effect and
        its save also runs again, so pass ``current_step().key`` to the outside
        system as its idempotency key.

        Raises ``WorkflowStepMismatch``, which fails the workflow without a
        retry, when the saved step at this place has another name or arguments.
        """
        if inspect.iscoroutinefunction(fn):
            raise TypeError(f"step {name!r} got an async function: use `await root.step_async(...)`")
        slot, arguments = self._prepare(name, fn, args, kwargs)
        run = self._native.begin_step(slot, arguments)
        if run.saved is not None:
            return json.loads(run.saved)
        with _running(name, run):
            result = json.dumps(fn(*args, **kwargs))
            self._native.save_step(run, result)
        return json.loads(result)

    def step_async(self, name: str, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Coroutine[Any, Any, Any]:
        """:meth:`step` for ``async def`` workflows; ``fn`` may be ``async def`` or not.

        The step takes its place when this is called, so ``asyncio.gather`` may
        run several steps at once as long as they are created in the same order.
        """
        slot, arguments = self._prepare(name, fn, args, kwargs)

        async def run_step() -> Any:
            run = self._native.begin_step(slot, arguments)
            if run.saved is not None:
                return json.loads(run.saved)
            with _running(name, run):
                value = fn(*args, **kwargs)
                if inspect.isawaitable(value):
                    value = await value
                result = json.dumps(value)
                self._native.save_step(run, result)
            return json.loads(result)

        return run_step()

    def submit_step(self, name: str, task: TaskHandle | ForeignTaskHandle, /, *args: Any, **kwargs: Any) -> Invocation:
        """Submit a child task as the step ``name``.

        When the workflow body runs again, the same step returns the child
        submitted before instead of a new one.
        """
        if not isinstance(task, (TaskHandle, ForeignTaskHandle)):
            raise TypeError(f"step {name!r}: submit_step needs a task; use step() for a plain function")
        self._require_outside_step()
        bound = inspect.signature(task._func).bind(*args, **kwargs)
        bound.apply_defaults()
        serialized = {k: json.dumps(v) for k, v in bound.arguments.items()}
        traceparent, tracestate = _current_trace_carrier()
        invocation_id = task._app._engine.submit_step(
            self._native,
            self._native.step_slot(name),
            task._language,
            task._module,
            task._name,
            serialized,
            traceparent,
            tracestate,
        )
        return Invocation(task._app, invocation_id)

    def _prepare(
        self, name: str, fn: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> tuple[WorkflowStepSlot, str]:
        if isinstance(fn, (TaskHandle, ForeignTaskHandle)):
            raise TypeError(f"step {name!r} got a task: use `root.submit_step(...)`")
        self._require_outside_step()
        try:
            given: Any = dict(inspect.signature(fn).bind(*args, **kwargs).arguments)
        except ValueError:  # some built-in functions have no signature
            given = [args, kwargs]
        try:
            arguments = json.dumps(given, sort_keys=True)
        except TypeError as error:
            raise TypeError(
                f"step {name!r}: its arguments are saved with it and must be JSON serializable ({error}); "
                "pass other objects through a closure or functools.partial"
            ) from error
        return self._native.step_slot(name), arguments

    @staticmethod
    def _require_outside_step() -> None:
        step = _CURRENT_STEP.get()
        if step is not None:
            raise RustvelloError(
                f"workflow steps, random(), utc_now() and uuid() cannot be used inside step {step.name!r}"
            )

    def __repr__(self) -> str:
        return "WorkflowRoot(...)"


@contextmanager
def _running(name: str, run: WorkflowStepRun) -> Iterator[None]:
    """Make the step visible to ``current_step()``; give its place back if it is not saved."""
    assert run.key is not None
    token = _CURRENT_STEP.set(CurrentStep(name, run.key))
    try:
        yield
    except BaseException:
        run.abandon()
        raise
    finally:
        _CURRENT_STEP.reset(token)
