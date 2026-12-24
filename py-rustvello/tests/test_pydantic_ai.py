"""Pydantic AI agents in workflows: finished model requests and tool calls are not repeated."""

# ruff: noqa: E402 - the imports need the optional package

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pydantic_ai.durable_exec.conformance", reason="needs the pydantic-ai extra")

from pydantic_ai import Agent, ModelRetry, RunContext
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.durable_exec.conformance import DurableEngineSuite, EngineRun
from pydantic_ai.exceptions import ModelHTTPError, UserError
from pydantic_ai.messages import (
    BinaryImage,
    FilePart,
    ModelMessage,
    ModelResponse,
    TextPart,
    ThinkingPart,
    ToolCallPart,
)
from pydantic_ai.models.fallback import FallbackModel
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.test import TestModel

import rustvello.pydantic_ai as backend
from rustvello import App, Invocation, current_step, get_current_num_retries, workflow_root
from rustvello.pydantic_ai import RustvelloDurability


@pytest.fixture(autouse=True)
def quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pydantic AI prints a banner and looks for updates on the network."""
    monkeypatch.setenv("PYDANTIC_AI_NO_BANNER", "1")
    monkeypatch.setenv("PYDANTIC_AI_NO_VERSION_CHECK", "1")


@pytest.fixture
def app(tmp_path: Path) -> App:
    return App(app_id="agents", backend="sqlite", db_path=str(tmp_path / "agents.db"))


def run(app: App, invocation: Invocation) -> Any:
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    while runner.run_one():
        pass
    return invocation.result(timeout=5)


def fail_first() -> None:
    if get_current_num_retries() == 0:
        raise RuntimeError("first attempt")


def scripted(*responses: ModelResponse, calls: list[str] | None = None) -> FunctionModel:
    """A model that gives ``responses`` in order and notes the step of each request in ``calls``."""

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if calls is not None:
            calls.append(current_step().name)
        return responses[sum(isinstance(message, ModelResponse) for message in messages)]

    return FunctionModel(respond)


def durable(model: FunctionModel | FallbackModel | TestModel, **options: Any) -> Agent[None, str]:
    return Agent(model, name="helper", capabilities=[RustvelloDurability()], **options)


def test_finished_work_is_not_repeated(app: App) -> None:
    calls: list[str] = []
    histories: list[list[ModelMessage]] = []
    first = ModelResponse(
        parts=[
            ThinkingPart("hm", signature="c2ln"),
            FilePart(BinaryImage(b"\x00\xff", media_type="image/png")),
            ToolCallPart("slow", {"city": "Oslo"}, tool_call_id="one"),
            ToolCallPart("quick", '{"city": "Lima"}', tool_call_id="two"),
        ]
    )
    agent = durable(scripted(first, ModelResponse(parts=[TextPart("done")]), calls=calls))

    @agent.tool_plain
    async def slow(city: str) -> str:
        await asyncio.sleep(0.05)
        calls.append(f"slow {city} {current_step().key[-1]}")
        return city

    @agent.tool_plain
    def quick(city: str) -> str:
        calls.append(f"quick {city} {current_step().key[-1]}")
        return city

    @app.workflow(max_retries=1)
    async def ask() -> list[str]:
        result = await agent.run("hello")
        histories.append(result.all_messages())
        fail_first()
        return [result.output, result.run_id]

    output, run_id = run(app, ask())
    assert output == "done"
    # One tool at a time, in the order of the response, although `quick` is faster.
    assert calls == ["helper__model.request", "slow Oslo 2", "quick Lima 3", "helper__model.request"]
    before, after = histories
    responses = [message for message in before if isinstance(message, ModelResponse)]
    assert responses[0].parts == first.parts, "nothing is lost in JSON"
    assert responses == [message for message in after if isinstance(message, ModelResponse)]
    assert {message.run_id for message in before + after} == {run_id}


def test_blocking_tool_knows_its_workflow(app: App) -> None:
    """Pydantic AI runs a ``def`` tool in another thread."""
    seen: dict[str, str] = {}
    call = ModelResponse(parts=[ToolCallPart("look", {}, tool_call_id="one")])
    agent = durable(scripted(call, ModelResponse(parts=[TextPart("done")])))

    @app.task
    def child() -> int:
        return 1

    @agent.tool_plain
    def look() -> str:
        current = app.current_invocation()
        assert current is not None
        workflow_root()
        seen["thread"] = threading.current_thread().name
        seen["current"] = current.invocation_id
        seen["child"] = str(child().id)
        return "ok"

    @app.workflow
    async def ask() -> str:
        seen["body"] = threading.current_thread().name
        return (await agent.run("hello")).output

    invocation = ask()
    assert run(app, invocation) == "done"
    assert seen["thread"] != seen["body"]
    assert seen["current"] == str(invocation.id)
    assert app._backend_objects is not None
    record = json.loads(app._backend_objects["state_backend"].get_invocation(seen["child"]))
    assert record["parent_invocation_id"] == str(invocation.id)
    assert record["workflow"]["workflow_id"] == str(invocation.id)


def test_blocking_workflow(app: App) -> None:
    calls: list[str] = []
    agent = durable(scripted(ModelResponse(parts=[TextPart("done")]), calls=calls))

    @app.workflow(max_retries=1)
    def ask() -> str:
        output = agent.run_sync("hello").output
        fail_first()
        return output

    assert run(app, ask()) == "done"
    assert len(calls) == 1


def test_failed_request_runs_again_alone(app: App) -> None:
    calls: list[str] = []

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        calls.append(f"model {current_step().key[-1]}")
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("look", {})])
        if calls.count("model 3") == 1:
            raise ModelHTTPError(503, "test")
        return ModelResponse(parts=[TextPart("done")])

    agent = durable(FunctionModel(respond))

    @agent.tool_plain
    def look() -> str:
        calls.append("look")
        return "seen"

    @app.workflow(max_retries=1, retry_for=(ModelHTTPError,))
    async def ask() -> str:
        return (await agent.run("hello")).output

    assert run(app, ask()) == "done"
    assert calls == ["model 1", "look", "model 3", "model 3"]


def test_tool_control_flow_is_saved(app: App) -> None:
    looked: list[int] = []
    calls = [ModelResponse(parts=[ToolCallPart("look", {"page": page})]) for page in (1, 2)]
    agent = durable(scripted(*calls, ModelResponse(parts=[TextPart("done")])))

    @agent.tool_plain
    def look(page: int) -> str:
        looked.append(page)
        if page == 1:
            raise ModelRetry("try the next page")
        return "seen"

    @app.workflow(max_retries=1)
    async def ask() -> str:
        output = (await agent.run("hello")).output
        fail_first()
        return output

    assert run(app, ask()) == "done"
    assert looked == [1, 2]


class IgnoreToolErrors(AbstractCapability[None]):
    async def on_tool_execute_error(self, ctx: RunContext[None], **details: Any) -> Any:
        return "failed"


def test_failed_tool_does_not_lend_its_key(app: App) -> None:
    keys: dict[int, set[str]] = {1: set(), 2: set()}
    results: list[list[Any]] = []
    calls = [ModelResponse(parts=[ToolCallPart("pay", {"customer": customer})]) for customer in (1, 2)]
    model = scripted(*calls, ModelResponse(parts=[TextPart("done")]))
    agent = Agent(model, name="helper", capabilities=[IgnoreToolErrors(), RustvelloDurability()])

    @agent.tool_plain
    def pay(customer: int) -> str:
        keys[customer].add(current_step().key)
        if customer == 1:
            raise TimeoutError("the payment may have gone through")
        return "paid"

    @app.workflow(max_retries=1)
    async def ask() -> str:
        result = await agent.run("hello")
        results.append(
            [
                part.content
                for message in result.all_messages()
                for part in message.parts
                if part.part_kind == "tool-return"
            ]
        )
        fail_first()
        return result.output

    assert run(app, ask()) == "done"
    assert results == [["failed", "paid"]] * 2
    assert len(keys[1]) == len(keys[2]) == 1 and keys[1] != keys[2]


def test_fallback_model_is_one_step(app: App) -> None:
    steps: list[str] = []

    def down(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        steps.append(current_step().key)
        raise ModelHTTPError(503, "down")

    def up(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        steps.append(current_step().key)
        return ModelResponse(parts=[TextPart("done")])

    agent = durable(FallbackModel(FunctionModel(down), FunctionModel(up)))

    @app.workflow(max_retries=1)
    async def ask() -> str:
        output = (await agent.run("hello")).output
        fail_first()
        return output

    assert run(app, ask()) == "done"
    assert len(steps) == 2 and len(set(steps)) == 1


def test_streamed_response_is_one_step(app: App) -> None:
    handled: list[tuple[str, str]] = []
    texts: list[str] = []

    async def on_events(ctx: RunContext[None], events: Any) -> None:
        async for event in events:
            handled.append((event.event_kind, current_step().name))

    model = TestModel(custom_output_text="a b c")
    agent = Agent(model, name="helper", capabilities=[RustvelloDurability(event_stream_handler=on_events)])

    @agent.tool_plain
    def look() -> str:
        return "seen"

    @app.workflow(max_retries=1)
    async def ask() -> str:
        async with agent.run_stream("hello") as stream:
            async for text in stream.stream_text(debounce_by=None):
                texts.append(text)
            output = await stream.get_output()
        texts.append("end")
        fail_first()
        return output

    assert run(app, ask()) == "a b c"
    half = len(texts) // 2
    assert texts[:half] == texts[half:], "the saved text is streamed again to the workflow"
    assert [kind for kind, _ in handled].count("function_tool_call") == 1, "the handler is not called again"
    assert {step for _, step in handled} == {"helper__model.request_stream", "helper__event_stream_handler"}


def test_runs_side_by_side_are_refused(app: App) -> None:
    calls: list[str] = []
    agent = durable(scripted(ModelResponse(parts=[TextPart("done")]), calls=calls))
    errors: list[BaseException] = []

    @app.workflow
    async def ask() -> list[str]:
        found = await asyncio.gather(agent.run("1"), agent.run("2"), return_exceptions=True)
        errors.extend(each for each in found if isinstance(each, BaseException))
        return [(await agent.run("3")).output, (await agent.run("4")).output]

    assert run(app, ask()) == ["done", "done"]
    assert len(calls) == 3
    [error] = errors
    assert isinstance(error, UserError) and "one after the other" in str(error)


def test_agent_called_by_a_tool(app: App) -> None:
    calls: list[str] = []
    inner = durable(scripted(ModelResponse(parts=[TextPart("inner")]), calls=calls))
    script = [ModelResponse(parts=[ToolCallPart(tool, {})]) for tool in ("in_step", "in_body")]
    outer = Agent(
        scripted(*script, ModelResponse(parts=[TextPart("done")]), calls=calls),
        name="outer",
        capabilities=[RustvelloDurability()],
    )

    @app.task
    def child() -> str:
        return "child"

    @outer.tool_plain
    async def in_step() -> str:
        return (await inner.run("hello")).output

    @outer.tool_plain(durable=False)
    async def in_body() -> str:
        """Not a step itself, so it can make steps: an agent's, and a child task."""
        workflow_root().submit_step("child", child)
        return (await inner.run("hello")).output

    @app.workflow(max_retries=1)
    async def ask() -> str:
        output = (await outer.run("hello")).output
        fail_first()
        return output

    assert run(app, ask()) == "done"
    assert calls == [
        "outer__model.request",
        "outer__function_toolset__<agent>.call_tool:in_step",
        "outer__model.request",
        "helper__model.request",
        "outer__model.request",
    ]


def run_until_done(app: App, invocation: Invocation) -> Any:
    """:func:`run`, also while the workflow only waits."""
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + 60
    while not invocation.status.is_terminal():
        assert time.monotonic() < deadline, f"still {invocation.status}"
        if not runner.run_one():
            time.sleep(0.01)
    return invocation.result(timeout=5)


def test_tool_waits_for_an_approval(app: App) -> None:
    calls: list[str] = []
    ask_refund = ModelResponse(parts=[ToolCallPart("refund", {"order": "42"}, tool_call_id="one")])
    agent = durable(scripted(ask_refund, ModelResponse(parts=[TextPart("refunded")]), calls=calls))

    def pay(order: str) -> None:
        calls.append(f"pay {order}")

    @agent.tool_plain(durable=False)
    async def refund(order: str) -> str:
        root = workflow_root()
        approval = await root.wait_signal_async(f"approve {order}")
        await root.sleep_async("cool down", 0.05)
        root.step("pay", pay, order)
        return f"approved by {approval['by']}"

    @app.workflow
    async def ask() -> str:
        return (await agent.run("refund order 42")).output

    invocation = ask()
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    assert runner.run_one()
    assert not runner.run_one(), "it waits without a worker"
    assert str(invocation.status) == "RETRY"
    assert invocation.send_signal("approve 42", {"by": "ana"})
    assert run_until_done(app, invocation) == "refunded"
    assert calls == ["helper__model.request", "pay 42", "helper__model.request"]


class BackgroundModel(FunctionModel):
    """A provider that is asked again later until its job is done."""

    def continuation_delay(self, response: ModelResponse) -> float | None:
        return 0.5  # a delay that is over before the workflow gets to it does not give the worker back


def test_polling_a_background_job_holds_no_worker(app: App) -> None:
    requests: list[str] = []
    bodies: list[int] = []

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        requests.append(current_step().key[-1])
        if len(requests) < 3:
            return ModelResponse(parts=[], state="suspended", provider_response_id="job")
        return ModelResponse(parts=[TextPart("done")])

    agent = durable(BackgroundModel(respond))

    @app.workflow
    async def ask() -> str:
        bodies.append(1)
        return (await agent.run("hello")).output

    assert run_until_done(app, ask()) == "done"
    assert len(requests) == 3, "no request is repeated"
    assert len(bodies) == 3, "each wait gives the worker back"


def test_outside_a_workflow_nothing_is_saved(app: App) -> None:
    agent = durable(TestModel(custom_output_text="done"))

    @app.task
    async def plain() -> str:
        return (await agent.run("hello")).output

    @app.workflow
    async def one_step() -> list[str]:
        async def ask() -> str:
            return (await agent.run("hello")).output

        root = workflow_root()
        return [await root.step_async("ask", ask), await root.step_async("next", lambda: current_step().key[-1])]

    assert agent.run_sync("hello").output == "done"
    assert run(app, plain()) == "done"
    assert run(app, one_step()) == ["done", "2"], "an agent inside a step takes no place of its own"


def test_package_does_not_need_pydantic_ai() -> None:
    code = """
import sys
sys.modules["pydantic_ai"] = None
import rustvello
try:
    import rustvello.pydantic_ai
except ImportError as error:
    print(error)
"""
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True, timeout=60)
    assert 'pip install "rustvello[pydantic-ai]"' in done.stdout


EXAMPLE = Path(__file__).parents[2] / "docs" / "_static" / "examples" / "pydantic_ai_agent.py"


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL")
def test_worker_killed_during_a_run(tmp_path: Path) -> None:
    """The documented example: its first worker is killed inside a tool, a second one finishes."""
    env = {**os.environ, "TRIP_FOLDER": str(tmp_path)}

    def start(role: str) -> subprocess.Popen[str]:
        return subprocess.Popen([sys.executable, str(EXAMPLE), role], env=env, stdout=subprocess.PIPE, text=True)

    client = start("submit")
    killed = start("crash")
    replacement = None
    try:
        assert killed.wait(timeout=60) == -signal.SIGKILL
        replacement = start("work")
        out, _ = client.communicate(timeout=60)
        assert json.loads(out) == {"weather": "sunny in Lisbon", "book": "booked Lisbon"}
    finally:
        for process in (client, killed, replacement):
            if process is not None:
                process.kill()
                process.wait()
    calls = [line.split() for line in (tmp_path / "calls.log").read_text().splitlines()]
    assert [what for what, _ in calls] == ["model", "weather", "book", "book", "model"]
    assert calls[2] == calls[3], "the interrupted tool ran again with the same key"
    assert len({key for _, key in calls}) == 4


units: list[str] = []
failed: list[str] = []


class Engine:
    """Runs the library's own durability checks: every run is one workflow, every recovery one more attempt."""

    name = "rustvello"

    def __init__(self, folder: Path) -> None:
        self._folder = folder
        self._next: dict[str, Callable[[], Awaitable[EngineRun]]] = {}

    def durability(self) -> RustvelloDurability[None]:
        return RustvelloDurability()

    async def run(self, agent: Agent[None, str], prompt: str) -> EngineRun:
        run_id = f"run{len(self._next)}"
        app = App(app_id=run_id, backend="sqlite", db_path=str(self._folder / f"{run_id}.db"))
        attempts: list[str | BaseException] = []

        @app.workflow(max_retries=5)
        async def ask() -> None:
            try:
                attempts.append((await agent.run(prompt)).output)
            except Exception as error:
                attempts.append(error)
            raise RuntimeError("one more attempt")

        ask()
        runner = app._build_runner(num_workers=1, idle_sleep_ms=1)

        async def attempt() -> EngineRun:
            units.clear()
            failed.clear()
            while not await asyncio.to_thread(runner.run_one):
                await asyncio.sleep(0.01)
            return EngineRun(run_id, attempts[-1], units=list(units), failed=list(failed))

        self._next[run_id] = attempt
        return await attempt()

    async def recover(self, run: EngineRun, *, after: int | None = None) -> EngineRun:
        return await self._next[run.id]()


class TestConformance(DurableEngineSuite):
    unlisted = "pending"  # a case that a later Pydantic AI adds must not break this suite

    @pytest.fixture
    def anyio_backend(self) -> str:
        return "asyncio"

    @pytest.fixture
    def can_fork_mid_run(self) -> bool:
        return False  # the kill test covers it

    @pytest.fixture
    def engine(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Engine:
        execute = backend._StepBackend.execute

        async def noted(self: Any, *, name: str, **options: Any) -> object:
            short = name.split("__", 1)[1]
            try:
                result = await execute(self, name=name, **options)
            except BaseException:
                failed.append(short)
                raise
            units.append(short)
            return result

        monkeypatch.setattr(backend._StepBackend, "execute", noted)
        return Engine(tmp_path)
