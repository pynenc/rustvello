# Pydantic AI agents

[Pydantic AI](https://pydantic.dev/docs/ai/) is a Python library for agents: a
language model that can call your functions ("tools") until it has an answer.
A run can take minutes and cost money. If the worker dies halfway, you do not
want to pay for the same answers again.

With Rustvello, every model request and every tool call of an agent is a
[saved step](workflows.md#saved-steps). When the workflow runs again, finished
ones return their saved result.

```bash
pip install "rustvello[pydantic-ai]"
```

This installs `pydantic-ai-slim`. Add the extra of your model provider, for
example `pip install "pydantic-ai-slim[openai]"`.

```python
from pydantic_ai import Agent
from rustvello import App, current_step
from rustvello.pydantic_ai import RustvelloDurability

app = App(backend="sqlite", db_path="./tasks.db")
agent = Agent(
    "openai:gpt-5.6-sol", name="support", capabilities=[RustvelloDurability()]
)


@agent.tool_plain
async def refund(order_id: str) -> str:
    return await bank.refund(order_id, idempotency_key=current_step().key)


@app.workflow(max_retries=3)
async def answer(question: str) -> str:
    result = await agent.run(question)
    return result.output
```

The agent needs a `name`. It is part of the step names, so do not change it, or
the names of its tools, while workflows are running. A blocking `def` workflow
works too, with `agent.run_sync(...)`.

## Try it

{download}`Download the demo <_static/examples/pydantic_ai_agent.py>` and run
`python pydantic_ai_agent.py`. It uses a test model, so it needs no API key. It
kills a worker with `SIGKILL` inside the `book` tool, starts another one, and
prints what really ran, with the key of each step:

```text
model …:step:1
weather …:step:2
book …:step:3
book …:step:3
model …:step:4
```

The first model request and `weather` ran once. `book` was interrupted, so it ran
again with the same key.

## What to know

- **A tool can still run twice**, if the worker dies after its effect and before
  its save. Send `current_step().key` to the outside system as its idempotency
  key: it is the same every time.
- **A failed request or tool call is not saved.** The error ends the run, and the
  next attempt of the workflow does only that call again. Set `max_retries`: it
  is `0` by default. `ModelRetry`, which asks the model to try again, is not a
  failure: it is saved like a result.
- **Tools run one at a time** in a workflow, in the order the model asked for
  them, because steps are matched by order.
- **One agent run at a time** in a workflow. `asyncio.gather` over two runs raises
  a `UserError`. Run them one after the other, or each in its own workflow.
- **Prompts are not compared.** If the workflow asks another question when it runs
  again, it gets the saved answer to the first one. Build prompts from the
  workflow's arguments and from saved steps.
- **Results are saved as JSON**, including messages, and are visible to whoever
  can read the backend. Tools must return something Pydantic can turn into JSON.
- **Only in the body of a workflow.** In a script, a plain task, a thread you start
  or `dev_mode_force_sync`, the agent runs normally and nothing is saved.
  Inside `root.step(...)`, the whole run is one step.
- **A tool that needs its own steps or child tasks** must be `async def` and have
  `durable=False`: `@agent.tool_plain(durable=False)`. It then runs in the
  workflow's body, and runs again on each attempt, so put its effects in steps.

## Ask a person first

A tool can wait for an approval, for minutes or weeks, without a worker. Make it
`durable=False`, wait for a [signal](workflows.md#wait-for-a-signal), and do the work
in a step:

```python
from datetime import timedelta
from rustvello import SignalTimeout, workflow_root


@agent.tool_plain(durable=False)
async def refund(order_id: str) -> str:
    root = workflow_root()
    try:
        approval = await root.wait_signal_async(
            f"approve {order_id}", timeout=timedelta(days=7)
        )
    except SignalTimeout:
        return "nobody approved the refund"
    if not approval["ok"]:
        return "the refund was refused"
    return root.step(f"refund {order_id}", bank.refund, order_id)
```

Your application sends the answer from any process:

```python
app.send_signal(workflow_id, "approve 42", {"ok": True})
```

If the same order can come up twice in one run, put something else in the name too:
of two signals with one name, the first counts.

## Limits

- **Streaming.** `run_stream` works, but the answer is one step: the workflow
  gets the text when the answer is complete, and gets it again on the next
  attempt. To see text as it arrives, give
  `RustvelloDurability(event_stream_handler=...)`; the handler is not called again
  for saved steps. A worker killed in the middle of an answer asks again from the
  start.
- **Fallback models.** Use `FallbackModel`: it is one step. With the
  `ModelFallback` capability each model is a step of its own, and if the first
  model works again on the next attempt, the workflow stops with
  `WorkflowStepMismatch`. In the same way, a tool error that a hook turns into a
  result is not saved, and the tool runs again.
- **`timeout=` of a run** counts again from the start on each attempt.
- **Waiting inside a run.** Polling a provider's background job is a durable
  sleep: it holds no worker. Pydantic AI's own deferred approval with a resume
  token is refused; use a [signal](#ask-a-person-first).
- **Traces.** Spans of an agent run are sent again when its steps are replayed.

Tested with Pydantic AI 2.84, with its
[checks for durable engines](https://pydantic.dev/docs/ai/capabilities/durable_execution/backends/#checking-an-engine).
MCP (Model Context Protocol) tools go through the same steps but are not part of
our tests.
