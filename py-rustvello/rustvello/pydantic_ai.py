"""Durable Pydantic AI agents: every model request and tool call is a saved workflow step.

Needs the ``pydantic-ai`` extra: ``pip install "rustvello[pydantic-ai]"``.
"""

from __future__ import annotations

import itertools
import threading
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import Any

from rustvello.rustvello import RustvelloError, WorkflowStepMismatch, WorkflowSuspended
from rustvello.steps import _CURRENT_STEP, _INLINE_ROOT, workflow_root

try:
    from pydantic_ai import RunContext
    from pydantic_ai.capabilities import WrapRunHandler
    from pydantic_ai.durable_exec import (
        JSON_CODEC,
        BaseDurabilityCapability,
        DurabilityEngineSpec,
        DurableOperationId,
        JournalCallableOperationBackend,
        RoleBasedOperationConfig,
        conversation_id_from_run_id,
    )
    from pydantic_ai.exceptions import UserError
    from pydantic_ai.run import AgentRunResult
    from pydantic_ai.tools import AgentDepsT
except ImportError as error:
    raise ImportError(
        'rustvello.pydantic_ai needs a recent Pydantic AI: pip install "rustvello[pydantic-ai]"'
    ) from error

__all__ = ["RustvelloDurability"]


class _AgentRun:
    """One agent run in a workflow body, and the count of its steps."""

    def __init__(self, run_id: str) -> None:
        self._id = run_id
        self._units = itertools.count(1)

    def next_unit(self) -> str:
        return f"{self._id}:{next(self._units)}"


_AGENT_RUN: ContextVar[_AgentRun | None] = ContextVar("rustvello_agent_run", default=None)


class _OpenRuns(threading.local):
    """The agent runs open on this thread, outermost first. A thread runs one workflow body at a time."""

    def __init__(self) -> None:
        self.stack: list[_AgentRun] = []


_OPEN_RUNS = _OpenRuns()


class _StepBackend(JournalCallableOperationBackend[None]):
    def __init__(self, agent_name: str, default_model_id: str | None) -> None:
        super().__init__(
            agent_name=agent_name,
            default_model_id=default_model_id,
            config=RoleBasedOperationConfig(model=None, event=None, capability=None, tool=None),
        )

    async def execute(
        self,
        *,
        operation_id: DurableOperationId,
        name: str,
        body: Callable[[], Awaitable[object]],
        cache_key: tuple[object, ...],
        config: None,
    ) -> object:
        # `cache_key` holds message timestamps, which differ on every attempt, so it cannot be the
        # step's argument. The unit can: without it, a tool that failed and is called again later
        # with other arguments would take the place, and the idempotency key, of the failed call.
        async def run(unit: str) -> object:
            return await body()

        root = workflow_root()
        agent_run = _AGENT_RUN.get()
        unit = agent_run.next_unit() if agent_run is not None else root.uuid()
        return await root.step_async(name, run, unit)


class RustvelloDurability(BaseDurabilityCapability[AgentDepsT]):
    """Pydantic AI capability that saves an agent's work as steps of the running workflow.

    Give the agent a ``name`` and this capability, and run it in the body of an
    ``@app.workflow``::

        agent = Agent("openai:gpt-5.6-sol", name="support", capabilities=[RustvelloDurability()])


        @app.workflow(max_retries=3)
        async def answer(question: str) -> str:
            result = await agent.run(question)
            return result.output

    When the body runs again (a retry, or its worker died), finished model
    requests and tool calls return their saved results. Tools of one response
    run one at a time, and a workflow can have only one agent run at a time.

    Anywhere else (a script, a plain task, inside a step) the agent runs as if
    the capability was not there: nothing is saved.
    """

    engine_spec = DurabilityEngineSpec(
        engine_name="Rustvello",
        durable_unit_noun="step",
        durable_container_noun="workflow",
        codec=JSON_CODEC,
        sequential_tools_in_durable_context=True,
        steps_identified_by_start_order=True,
        nondeterminism_error_types=(WorkflowStepMismatch,),
        control_flow_error_types=(WorkflowSuspended,),
    )

    @property
    def in_durable_context(self) -> bool:
        """Whether this is the body of a workflow, outside its steps."""
        if _CURRENT_STEP.get() is not None or _INLINE_ROOT.get() is not None:
            return False
        try:
            workflow_root()
        except RustvelloError:
            return False
        return True

    @property
    def in_durable_unit(self) -> bool:
        """Whether this is inside a step, also one the workflow made itself."""
        return _CURRENT_STEP.get() is not None or super().in_durable_unit

    def get_durable_operation_backend(self) -> _StepBackend:
        return _StepBackend(self.name, self.default_model_id)

    async def durable_sleep(self, seconds: float) -> None:
        """Sleep without a worker, for example between two looks at a provider's background job."""
        await workflow_root().sleep_async(f"{self.name}__sleep", seconds)

    def get_default_run_id(self) -> str | None:
        return workflow_root().uuid() if self.in_durable_context else None

    def get_default_conversation_id(self, run_id: str) -> str | None:
        return conversation_id_from_run_id(run_id) if self.in_durable_context else None

    async def wrap_run(self, ctx: RunContext[AgentDepsT], *, handler: WrapRunHandler) -> AgentRunResult[Any]:
        if not self.in_durable_context:
            return await handler()
        stack = _OPEN_RUNS.stack
        # A run started by the innermost open run waits for it. Any other one runs beside it, and
        # the two could take their steps in another order next time.
        if stack and stack[-1] is not _AGENT_RUN.get():
            raise UserError(
                f"Agent {self.name!r} was started while another agent run of the same workflow was in progress. "
                "Rustvello matches steps by order, so run the agents one after the other, "
                "or each in its own child workflow."
            )
        # Not `ctx.run_id`: the caller may choose that one, and choose another on the next attempt.
        run = _AgentRun(workflow_root().uuid())
        stack.append(run)
        token = _AGENT_RUN.set(run)
        try:
            return await super().wrap_run(ctx, handler=handler)
        finally:
            _AGENT_RUN.reset(token)
            stack.remove(run)
