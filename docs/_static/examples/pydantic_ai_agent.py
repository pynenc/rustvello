"""An AI agent that survives `kill -9`: finished model calls and tools are not repeated.

    pip install "rustvello[pydantic-ai]"
    python pydantic_ai_agent.py

It uses Pydantic AI's test model, so it needs no API key. The test model calls
every tool once and then answers with their results. Everything is stored in a
temporary folder, removed at the end.
"""

import os
import signal
import subprocess
import sys
import tempfile

from pathlib import Path

from pydantic_ai import Agent
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models import ModelRequestParameters
from pydantic_ai.models.test import TestModel
from pydantic_ai.settings import ModelSettings
from rustvello import App, AppConfig, current_step
from rustvello.pydantic_ai import RustvelloDurability

FOLDER = Path(os.environ.get("TRIP_FOLDER", "."))
ROLE = sys.argv[1] if len(sys.argv) > 1 else "demo"

app = App(
    "trips",
    backend="sqlite",
    db_path=str(FOLDER / "trips.db"),
    # A worker counts as dead after 2 silent seconds here; the default is 5 minutes.
    config=AppConfig(
        app_id="trips",
        heartbeat_interval_seconds=1,
        runner_dead_after_seconds=2,
        recovery_check_interval_seconds=1,
    ),
)


def note(what: str) -> None:
    """Write down what really ran, with the key of its step."""
    with (FOLDER / "calls.log").open("a") as log:
        log.write(f"{what} {current_step().key}\n")


class LoggedModel(TestModel):
    """The test model, writing down each request."""

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        """Answer one model request."""
        note("model")
        return await super().request(messages, model_settings, model_request_parameters)


# A real agent would name a real model here, for example "openai:gpt-5.6-sol".
agent = Agent(LoggedModel(), name="trip", capabilities=[RustvelloDurability()])


@agent.tool_plain
def weather() -> str:
    """Look up the weather."""
    note("weather")
    return "sunny in Lisbon"


@agent.tool_plain
def book() -> str:
    """Book the hotel. A real tool sends `current_step().key` as idempotency key."""
    note("book")
    if ROLE == "crash":
        os.kill(os.getpid(), signal.SIGKILL)
    return "booked Lisbon"


@app.workflow(max_retries=3)
async def plan_trip(wish: str) -> str:
    """Run the agent; each model request and tool call is a saved step."""
    result = await agent.run(wish)
    return result.output


def start(role: str) -> subprocess.Popen[bytes]:
    """Start this file again in another process."""
    return subprocess.Popen([sys.executable, __file__, role])


def demo() -> None:
    """Kill the first worker inside the `book` tool and let a second one finish."""
    client, first = start("submit"), start("crash")
    second = None
    try:
        first.wait()
        print("worker 1 was killed inside `book`", flush=True)
        second = start("work")
        client.wait()
        print("what really ran, with the key of each step:")
        print((FOLDER / "calls.log").read_text(), end="")
    finally:
        for process in (client, first, second):
            if process is not None:
                process.kill()
                process.wait()


if __name__ == "__main__":
    if ROLE == "demo":
        with tempfile.TemporaryDirectory() as folder:
            os.environ["TRIP_FOLDER"] = folder
            FOLDER = Path(folder)
            demo()
    elif ROLE == "submit":
        print(plan_trip("A weekend in Lisbon").result(timeout=60))
    else:
        app.run()
