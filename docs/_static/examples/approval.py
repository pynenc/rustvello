"""A refund that waits for a person, and holds no worker while it waits."""

from datetime import timedelta

from rustvello import App, workflow_root

app = App(backend="sqlite", db_path="./tasks.db")


def ask_manager(order_id: str) -> None:
    """Send your mail or chat message here."""
    print(f"refund {order_id}?")


@app.workflow
def refund(order_id: str) -> str:
    """Ask once, then wait for up to a week."""
    root = workflow_root()
    root.step("ask", ask_manager, order_id)
    answer = root.wait_signal("approval", timeout=timedelta(days=7))
    return f"{order_id} {'refunded' if answer['ok'] else 'refused'}"


if __name__ == "__main__":
    app.run(block=False)
    workflow = refund("order-1")
    # From your web app, days later:
    app.send_signal(workflow, "approval", {"ok": True})
    print(workflow.result(timeout=30))
    app.stop()
