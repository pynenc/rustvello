"""A first task with Rustvello."""

from rustvello import App

app = App(backend="sqlite", db_path="./tasks.db")


@app.task(max_retries=3)
def ship_order(order_id: str) -> str:
    """Run in a worker, up to four times if it fails."""
    return f"{order_id} shipped"


if __name__ == "__main__":
    app.run(block=False)  # a worker in this process, enough for a first try
    print(ship_order("order-1").result(timeout=30))
    app.stop()
