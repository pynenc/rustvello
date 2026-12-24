"""Group, chain and chord: a callback that runs when invocations finish, with no worker waiting.

Members are invocations you already submitted. The join is stored next to
them; when the last member reaches a final status, the callback is submitted
once, with the members' results in member order::

    a, b, c = price(1), price(2), price(3)
    handle = app.group([a, b, c]).then(total)          # total(results=[...])
    handle = app.chord([a, b, c], total)               # the same
    handle.result(timeout=30)

    handle = app.chain(fetch_price(1), total, (send_receipt, {"email": "a@example.org"}))
    # total(result=<fetch_price result>), then send_receipt(result=<total result>, email=...)

With ``on_member_failure="fail"`` (the default) a member that does not succeed
fails the join: the callback never runs and :meth:`JoinHandle.result` raises
that member's error. With ``"call"`` the callback runs anyway and receives,
for that member, ``{"rustvello_error": {"invocation_id", "status",
"error_type", "message"}}`` in place of its result (see :func:`is_member_error`).
"""

from __future__ import annotations

import json
import time
from collections.abc import Generator, Iterable, Sequence
from typing import TYPE_CHECKING, Any

from rustvello.app import Invocation, _poll_rounds, _wait, _wait_async
from rustvello.rustvello import InvocationCancelledError, InvocationId, InvocationStatus

if TYPE_CHECKING:
    from rustvello.app import App, ForeignTaskHandle, TaskHandle

    Handle = TaskHandle | ForeignTaskHandle

__all__ = ["JOIN_ERROR_KEY", "Group", "JoinHandle", "chain", "is_member_error"]

JOIN_ERROR_KEY = "rustvello_error"
_POLICIES = ("fail", "call")


def is_member_error(value: Any) -> bool:
    """Whether a value received by a ``on_member_failure="call"`` callback describes a failed member."""
    return isinstance(value, dict) and set(value) == {JOIN_ERROR_KEY}


def _step(
    handle: Handle, kwargs: dict[str, Any], arg_name: str, *, single_result: bool = False
) -> tuple[str, str, str, dict[str, str], str, bool]:
    if arg_name in kwargs:
        raise ValueError(f"{arg_name!r} receives the joined results; do not pass it as an extra argument")
    return (
        handle._language,
        handle._module,
        handle._name,
        {key: json.dumps(value) for key, value in kwargs.items()},
        arg_name,
        single_result,
    )


class JoinHandle:
    """Handle to a stored join. Its final callback may not exist yet: until then it is pending."""

    def __init__(
        self,
        app: App,
        join_id: str | None,
        invocation_id: InvocationId,
        *,
        sync_invocation: Invocation | None = None,
    ) -> None:
        self._app = app
        self._join_id = join_id
        self._invocation_id = invocation_id
        self._sync_invocation = sync_invocation

    @property
    def join_id(self) -> str | None:
        """Id of the stored join (for a chain, its first link); ``None`` in synchronous dev mode."""
        return self._join_id

    @property
    def invocation_id(self) -> InvocationId:
        """Invocation id of the final callback, known before it is submitted."""
        return self._invocation_id

    @property
    def invocation(self) -> Invocation:
        """The final callback as an :class:`Invocation` (it may not be submitted yet)."""
        if self._sync_invocation is not None:
            return self._sync_invocation
        return Invocation(self._app, self._invocation_id)

    @property
    def status(self) -> InvocationStatus:
        """The final callback's status; ``PENDING`` until it is submitted, ``FAILED`` when a member failed the join."""
        if self._sync_invocation is not None:
            return self._sync_invocation.status
        state, _, _ = self._app._engine.join_outcome(self._stored_join_id())
        if state == "failed":
            return InvocationStatus.failed()
        if state == "submitted":
            return self._app._engine.get_status(self._invocation_id)
        return InvocationStatus.pending()

    def _stored_join_id(self) -> str:
        """The stored join's id; only synchronous dev mode has none."""
        if self._join_id is None:
            raise RuntimeError("this join ran synchronously and has no stored join")
        return self._join_id

    def _check(self) -> bool:
        """``True`` once the final callback is submitted; raises when the join failed."""
        state, member, member_status = self._app._engine.join_outcome(self._stored_join_id())
        if state == "failed":
            if member_status == "CANCELLED":
                raise InvocationCancelledError(f"member {member} of join {self._join_id} was cancelled")
            if member is None:
                raise RuntimeError(f"join {self._join_id} failed")
            message = self._app._failure_message(InvocationId.from_string(member))
            raise RuntimeError(f"Task failed: {message}")
        return state == "submitted"

    def _until_submitted(self, deadline: float, timeout: float) -> Generator[None, None, Any]:
        """Wait for the members, whichever they are now: those of a chain change as it moves on."""

        def poll() -> tuple[bool, None]:
            submitted = self._check()
            if not submitted and time.monotonic() >= deadline:
                raise TimeoutError(f"join {self._join_id} still waiting after {timeout}s")
            return submitted, None

        return _poll_rounds(self._app, poll, lambda: [], self._stored_join_id())

    def result(self, timeout: float = 60.0, poll_interval: float = 0.05) -> Any:
        """Block until the final callback's result is available (same errors as :meth:`Invocation.result`).

        Raises ``RuntimeError`` with the failed member's error when a member failed the join.
        """
        if self._sync_invocation is not None:
            return self._sync_invocation.result()
        deadline = time.monotonic() + timeout
        _wait(self._until_submitted(deadline, timeout), poll_interval)
        remaining = max(0.0, deadline - time.monotonic())
        return Invocation(self._app, self._invocation_id).result(timeout=remaining, poll_interval=poll_interval)

    async def result_async(self, timeout: float = 60.0, poll_interval: float = 0.05) -> Any:
        """Await the final callback's result without blocking the event loop."""
        if self._sync_invocation is not None:
            return self._sync_invocation.result()
        deadline = time.monotonic() + timeout
        await _wait_async(self._until_submitted(deadline, timeout), poll_interval)
        remaining = max(0.0, deadline - time.monotonic())
        return await Invocation(self._app, self._invocation_id).result_async(
            timeout=remaining, poll_interval=poll_interval
        )

    def __repr__(self) -> str:
        return f"JoinHandle(join_id={self._join_id!r}, invocation_id={str(self._invocation_id)!r})"


class Group:
    """Already-submitted invocations whose results feed one callback; see :meth:`then`."""

    def __init__(self, app: App, invocations: Iterable[Invocation]) -> None:
        self._app = app
        self._members = list(invocations)
        if not self._members:
            raise ValueError("a group needs at least one invocation")

    @property
    def invocations(self) -> list[Invocation]:
        return list(self._members)

    def then(
        self,
        callback: Handle,
        *,
        results_arg: str = "results",
        on_member_failure: str = "fail",
        **extra_kwargs: Any,
    ) -> JoinHandle:
        """Run ``callback(**extra_kwargs, <results_arg>=[member results...])`` once every member is final."""
        if on_member_failure not in _POLICIES:
            raise ValueError(f'on_member_failure must be "fail" or "call", not {on_member_failure!r}')
        if self._app._dev_mode_force_sync:
            results = [member.result() for member in self._members]
            invocation = callback(**extra_kwargs, **{results_arg: results})
            return JoinHandle(self._app, None, invocation.id, sync_invocation=invocation)
        step = _step(callback, extra_kwargs, results_arg)
        join_id, final_id = self._app._engine.create_join(
            [str(member.id) for member in self._members], [step], on_member_failure
        )
        return JoinHandle(self._app, join_id, final_id)


def chain(
    app: App,
    first: Invocation,
    steps: Sequence[Handle | tuple[Handle, dict[str, Any]]],
    *,
    result_arg: str = "result",
) -> JoinHandle:
    """Run each step with the previous result in ``result_arg``; see :meth:`App.chain`."""
    if not steps:
        raise ValueError("a chain needs at least one step after the first invocation")
    normalized: list[tuple[Handle, dict[str, Any]]] = [
        (step[0], dict(step[1])) if isinstance(step, tuple) else (step, {}) for step in steps
    ]
    if app._dev_mode_force_sync:
        invocation = first
        for handle, kwargs in normalized:
            invocation = handle(**kwargs, **{result_arg: invocation.result()})
        return JoinHandle(app, None, invocation.id, sync_invocation=invocation)
    specs = [_step(handle, kwargs, result_arg, single_result=True) for handle, kwargs in normalized]
    join_id, final_id = app._engine.create_join([str(first.id)], specs, "fail")
    return JoinHandle(app, join_id, final_id)
