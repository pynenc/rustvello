"""Workflow root handle: deterministic values, saved steps, sleeps and signals."""

from __future__ import annotations

import contextvars
import dataclasses
import inspect
import json
import random
import uuid
from collections.abc import Callable, Coroutine, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from rustvello.app import ForeignTaskHandle, Invocation, TaskHandle, _current_trace_carrier
from rustvello.rustvello import RustvelloError, WorkflowStepRun, WorkflowStepSlot, WorkflowSuspended
from rustvello.rustvello import WorkflowRoot as _NativeRoot
from rustvello.rustvello import workflow_root as _native_root

__all__ = ["CurrentStep", "SignalTimeout", "WorkflowRoot", "current_step", "workflow_root"]

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclasses.dataclass(frozen=True)
class CurrentStep:
    """The workflow step whose function is running."""

    name: str
    key: str
    """The same text on every attempt: the idempotency key for the step's outside effect."""


class SignalTimeout(TimeoutError):
    """No signal arrived within the ``timeout`` of ``wait_signal``."""


_CURRENT_STEP: contextvars.ContextVar[CurrentStep | None] = contextvars.ContextVar("rustvello_step", default=None)


def current_step() -> CurrentStep:
    """The step running now; raises ``RustvelloError`` outside a step function."""
    step = _CURRENT_STEP.get()
    if step is None:
        raise RustvelloError("current_step() is only available inside a workflow step")
    return step


class _InlineStep:
    """A step, sleep or signal of :class:`_InlineRoot`: its place and its run in one."""

    saved = None

    def __init__(self, root: _InlineRoot, name: str, arguments: str | None, position: int) -> None:
        self.name = name
        self.key = f"{root.workflow_id}:step:{position}"
        self._root = root
        self._place = (name, arguments)
        self._position = position

    def abandon(self) -> None:
        self._root.failed[self._place] = self._position


class _InlineRoot:
    """The native root's part in synchronous dev mode, where the body runs once, in the caller.

    No attempt follows, so nothing is saved, and a sleep is over at once: a test must
    not wait for days.
    """

    def __init__(self, workflow_id: str) -> None:
        self.workflow_id = workflow_id
        self.failed: dict[tuple[str, str | None], int] = {}
        """Places of failed steps: the same step called again gets the same key, as with a worker."""
        self._last = 0

    def random(self) -> float:
        return random.random()

    def utc_now(self) -> str:
        return datetime.now(UTC).isoformat()

    def uuid(self) -> str:
        return str(uuid.uuid4())

    def step_slot(self, name: str, arguments: str | None = None) -> _InlineStep:
        position = self.failed.pop((name, arguments), None)
        if position is None:
            self._last += 1
            position = self._last
        return _InlineStep(self, name, arguments, position)

    def begin_step(self, step: _InlineStep) -> _InlineStep:
        return step

    def save_step(self, step: _InlineStep, result: str) -> None:
        """Nothing runs this step again."""

    def wait_slot(self, name: str) -> _InlineStep:
        return self.step_slot(name)

    def begin_sleep(self, step: _InlineStep, until: int) -> bool:
        return True

    def begin_signal(self, step: _InlineStep, timeout: float | None) -> tuple[bool, str | None]:
        raise RustvelloError(
            f"wait_signal({step.name!r}) needs a worker: in synchronous dev mode (dev_mode_force_sync) the "
            "workflow runs inside the call, so nobody can send it a signal. Replace the workflow with "
            "app.mock(), or test with a worker"
        )


_INLINE_ROOT: contextvars.ContextVar[_InlineRoot | None] = contextvars.ContextVar("rustvello_inline_root", default=None)


@contextmanager
def _inline_body(invocation_id: str, is_workflow: bool) -> Iterator[None]:
    """Around a task body in synchronous dev mode: it sees its own workflow root and step, not its caller's."""
    root = _INLINE_ROOT.set(_InlineRoot(invocation_id) if is_workflow else None)
    step = _CURRENT_STEP.set(None)
    try:
        yield
    finally:
        _CURRENT_STEP.reset(step)
        _INLINE_ROOT.reset(root)


def workflow_root() -> WorkflowRoot:
    """The root handle of the running workflow.

    Raises ``RustvelloError`` outside the invocation that defines the workflow. In
    synchronous dev mode the workflow runs once and nothing is saved: a sleep ends at
    once, and ``wait_signal`` raises ``RustvelloError``.
    """
    inline = _INLINE_ROOT.get()
    return WorkflowRoot(_native_root() if inline is None else cast(_NativeRoot, inline))


class WorkflowRoot:
    """Deterministic values, saved steps and waits of the running workflow (see :func:`workflow_root`)."""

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
        slot = self._prepare(name, fn, args, kwargs)
        run = self._native.begin_step(slot)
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
        slot = self._prepare(name, fn, args, kwargs)

        async def run_step() -> Any:
            run = self._native.begin_step(slot)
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
        if _INLINE_ROOT.get() is not None:
            return task(*args, **kwargs)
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

    def sleep(self, name: str, duration: float | timedelta) -> None:
        """Sleep for ``duration`` (seconds or a ``timedelta``) without using a worker.

        The workflow leaves the body here with ``WorkflowSuspended`` and runs it
        again from the top when the time has come; this call then returns at
        once. So code above the sleep runs again: put effects in steps. Do not
        catch ``WorkflowSuspended`` (``except Exception`` does not);
        ``finally`` blocks run each time.

        The first call fixes the end: another duration later does not move it.
        It never ends early, uses up no retry and does not count for the
        workflow's ``timeout``. It cannot run beside other steps
        (``asyncio.gather``) or inside one.
        """
        self.sleep_until(name, _from_now(name, duration))

    def sleep_until(self, name: str, when: datetime) -> None:
        """:meth:`sleep` until ``when``, a ``datetime`` with a timezone."""
        until = _epoch_ms(name, when)
        self._sleep(name, self._wait_slot(name), until)

    def sleep_async(self, name: str, duration: float | timedelta) -> Coroutine[Any, Any, None]:
        """:meth:`sleep` for ``async def`` workflows; await it on its own."""
        return self.sleep_until_async(name, _from_now(name, duration))

    def sleep_until_async(self, name: str, when: datetime) -> Coroutine[Any, Any, None]:
        """:meth:`sleep_until` for ``async def`` workflows; await it on its own."""
        until = _epoch_ms(name, when)
        slot = self._wait_slot(name)

        async def run_sleep() -> None:
            self._sleep(name, slot, until)

        return run_sleep()

    def wait_signal(self, name: str, timeout: float | timedelta | None = None) -> Any:
        """Wait for the signal ``name`` without using a worker, and return its value.

        Send it with ``app.send_signal(workflow, name, value)`` from any process;
        one sent before this call is kept. The value comes back as JSON gives
        it. The body is left and run again as in :meth:`sleep`.

        Raises ``SignalTimeout`` when ``timeout`` (seconds or a ``timedelta``,
        counted from the first call) passed first. That is saved: a signal that
        arrives later does not change it.
        """
        seconds = _timeout_seconds(name, timeout)
        return self._receive(name, self._wait_slot(name), seconds)

    def wait_signal_async(self, name: str, timeout: float | timedelta | None = None) -> Coroutine[Any, Any, Any]:
        """:meth:`wait_signal` for ``async def`` workflows; await it on its own."""
        seconds = _timeout_seconds(name, timeout)
        slot = self._wait_slot(name)

        async def run_wait() -> Any:
            return self._receive(name, slot, seconds)

        return run_wait()

    def _wait_slot(self, name: str) -> WorkflowStepSlot:
        self._require_outside_step()
        return self._native.wait_slot(name)

    def _sleep(self, name: str, slot: WorkflowStepSlot, until: int) -> None:
        if not self._native.begin_sleep(slot, until):
            raise _suspended(name)

    def _receive(self, name: str, slot: WorkflowStepSlot, timeout: float | None) -> Any:
        over, value = self._native.begin_signal(slot, timeout)
        if not over:
            raise _suspended(name)
        if value is None:
            raise SignalTimeout(f"signal {name!r} did not arrive in time")
        return json.loads(value)

    def _prepare(
        self, name: str, fn: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> WorkflowStepSlot:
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
        return self._native.step_slot(name, arguments)

    @staticmethod
    def _require_outside_step() -> None:
        step = _CURRENT_STEP.get()
        if step is not None:
            raise RustvelloError(
                "workflow steps, sleeps, signals, random(), utc_now() and uuid() "
                f"cannot be used inside step {step.name!r}"
            )

    def __repr__(self) -> str:
        return "WorkflowRoot(...)"


def _suspended(name: str) -> WorkflowSuspended:
    error = WorkflowSuspended(f"the workflow is suspended by {name!r}; this attempt ends here")
    error.waiting = name
    return error


def _length(name: str, duration: float | timedelta) -> timedelta:
    try:
        length = duration if isinstance(duration, timedelta) else timedelta(seconds=duration)
        datetime.now(UTC) + length  # fails when the end has no date
    except (OverflowError, ValueError) as error:
        raise ValueError(f"{name!r} cannot wait for {duration!r}: {error}") from error
    return length


# A negative time is over, not an error: when the body runs again after a wait,
# a duration computed as `deadline - now` is negative.


def _from_now(name: str, duration: float | timedelta) -> datetime:
    return datetime.now(UTC) + _length(name, duration)


def _timeout_seconds(name: str, timeout: float | timedelta | None) -> float | None:
    return None if timeout is None else max(_length(name, timeout).total_seconds(), 0.0)


def _epoch_ms(name: str, when: datetime) -> int:
    if when.utcoffset() is None:
        raise ValueError(f"sleep {name!r}: {when!r} has no timezone; give one, for example datetime.now(UTC) + ...")
    return -((_EPOCH - when) // timedelta(milliseconds=1))  # rounded up: never early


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
