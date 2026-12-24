"""Combine several result files into the tables of docs/benchmarks.md: median and range per system.

python benchmarks/summarize.py benchmarks/results/<stamp>-r*.json
"""

from __future__ import annotations

import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

# Column titles, in the order of the page. A label that is not listed gets its own table.
MAIN = {
    "rustvello-sqlite (idle_sleep_ms=50)": "rustvello-sqlite",
    "rustvello-postgres (idle_sleep_ms=50)": "rustvello-postgres",
    "rustvello-redis (idle_sleep_ms=50)": "rustvello-redis",
    "rustvello-mongo (idle_sleep_ms=50)": "rustvello-mongo",
    "rustvello-rabbitmq (idle_sleep_ms=50)": "rustvello-rabbitmq",
    "celery-redis": "celery-redis",
    "celery-rabbitmq": "celery-rabbitmq",
    "dbos-postgres (poll_ms=1000, slots=4)": "dbos-postgres, 1 s poll (its default)",
    "dbos-postgres (poll_ms=50, slots=4)": "dbos-postgres, 50 ms poll",
}
TUNED = {
    "rustvello-sqlite (idle_sleep_ms=5)": "rustvello-sqlite, 5 ms",
    "rustvello-postgres (idle_sleep_ms=5)": "rustvello-postgres, 5 ms",
    "dbos-postgres (poll_ms=5, slots=4)": "dbos-postgres, 5 ms",
    "dbos-postgres (poll_ms=1000, slots=no limit)": "dbos-postgres, 1 s, no slot limit",
}
SERVICES = {
    "rustvello-sqlite": "none",
    "rustvello-postgres": "PostgreSQL",
    "rustvello-redis": "Redis",
    "rustvello-mongo": "MongoDB",
    "rustvello-rabbitmq": "RabbitMQ + MongoDB",
    "celery-redis": "Redis",
    "celery-rabbitmq": "RabbitMQ + PostgreSQL",
    "dbos-postgres": "PostgreSQL",
}


def total_cpu(phase: dict[str, Any]) -> float:
    return round(phase.get("client_cpu_s", 0) + phase["worker_cpu_s"] + sum(phase["storage_cpu_s"].values()), 2)


# A getter that raises KeyError or returns None means "not measured" (older files, other platforms).
METRICS = {
    "End-to-end p50 (ms)": lambda r: r["latency"]["end_to_end_ms"]["p50"],
    "End-to-end p95 (ms)": lambda r: r["latency"]["end_to_end_ms"]["p95"],
    "End-to-end p99 (ms)": lambda r: r["latency"]["end_to_end_ms"]["p99"],
    "Submit to executed p50 (ms)": lambda r: r["latency"]["submit_to_executed_ms"]["p50"],
    "Burst throughput (tasks/s)": lambda r: r["throughput"]["completed_per_s"],
    "Burst CPU s (client + worker + storage)": lambda r: total_cpu(r["throughput"]),
    "Idle CPU s per 10 s (worker + storage)": lambda r: total_cpu(r["idle"]),
    "Worker peak RSS (MB)": lambda r: r["throughput"]["worker_peak_rss_mb"],
    "Worker memory, shared pages split (MB)": lambda r: r["throughput"]["worker_pss_mb"],
    "Recovery after SIGKILL (s)": lambda r: r["recovery"]["kill_to_result_s"],
    "Task body runs per recovered task": lambda r: r["recovery"]["body_executions"],
}
BULK = {
    "Submitted, one call per task (tasks/s)": lambda r: r["throughput"]["submit_per_s"],
    "Submitted, bulk call (tasks/s)": lambda r: r["bulk"]["submit_per_s"],
    "Burst throughput, one call per task (tasks/s)": lambda r: r["throughput"]["completed_per_s"],
    "Burst throughput, bulk call (tasks/s)": lambda r: r["bulk"]["completed_per_s"],
    "Burst CPU s, bulk call (client + worker + storage)": lambda r: total_cpu(r["bulk"]),
}


def cell(results: list[dict[str, Any]], get: Any) -> str:
    flat: list[float] = []
    for result in results:
        try:
            value = get(result)
        except KeyError:
            continue
        flat += [v for v in (value if isinstance(value, list) else [value]) if v is not None]
    if not flat:
        return "not measured"
    if len(set(flat)) == 1:
        return f"{flat[0]:g}"
    return f"{statistics.median(flat):.5g} ({min(flat):.5g}-{max(flat):.5g})"


def table(columns: dict[str, str], by_label: dict[str, list[dict[str, Any]]], metrics: dict[str, Any]) -> list[str]:
    lines = ["| Metric | " + " | ".join(columns.values()) + " |", "| --- |" + " --- |" * len(columns)]
    for name, get in metrics.items():
        lines.append(f"| {name} | " + " | ".join(cell(by_label[label], get) for label in columns) + " |")
    if metrics is METRICS:
        lines.append(
            "| Services to operate | " + " | ".join(SERVICES.get(label.split(" ")[0], "") for label in columns) + " |"
        )
    return lines


def bulk_calls(columns: dict[str, str], by_label: dict[str, list[dict[str, Any]]]) -> str:
    calls = (by_label[label][0].get("bulk", {}).get("call", "none") for label in columns)
    return "| Bulk call | " + " | ".join(calls) + " |"


def render(paths: list[Path]) -> str:
    reports = [json.loads(path.read_text()) for path in paths]
    by_label: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for report in reports:
        for result in report["results"]:
            by_label[result["system"]].append(result)
    main_table = {label: title for label, title in MAIN.items() if label in by_label}
    tuned = {label: title for label, title in TUNED.items() if label in by_label}
    other = {label: label for label in by_label if label not in MAIN and label not in TUNED}

    lines = []
    if any(flag in report["command"] for report in reports for flag in ("--smoke", "--allow-busy")):
        lines += ["**Not fit for publication: a smoke run, or a run on a machine that may have been busy.**", ""]
    for heading, columns in (("Results", main_table), ("Other settings", tuned), ("Not on the page", other)):
        if columns:
            lines += [f"## {heading}", "", *table(columns, by_label, METRICS), ""]
    if with_bulk := {
        label: title for label, title in (main_table | tuned).items() if any("bulk" in r for r in by_label[label])
    }:
        first, *rest = table(with_bulk, by_label, BULK)
        lines += ["## Bulk submit", "", first, rest[0], bulk_calls(with_bulk, by_label), *rest[1:], ""]

    lines += ["## Machine and versions", ""]
    machine = {k: v for k, v in reports[0]["machine"].items() if not k.startswith("load_average")}
    lines += [f"- {key}: {value}" for key, value in machine.items()]
    lines.append("- versions: " + ", ".join(f"{name} {v}" for name, v in reports[0]["versions"].items()))
    if len({json.dumps(report["versions"], sort_keys=True) for report in reports}) > 1:
        lines.append("- **these files do not all have the same versions**")
    loads = [
        report["machine"][key][0] for report in reports for key in ("load_average_at_start", "load_average_at_end")
    ]
    lines.append(f"- 1-minute load average at start/end of the repetitions: {min(loads):g}-{max(loads):g}")
    if busy := [r["before"]["cpu_busy_percent"] for report in reports for r in report["results"] if "before" in r]:
        lines.append(f"- CPU use before each system, containers idle: {min(busy):g}-{max(busy):g}%")
    lines.append("- repetitions per system: " + ", ".join(f"{label}: {len(rs)}" for label, rs in by_label.items()))
    for report in reports:
        lines += [f"- **failed**: {f['system']}: {f['error']}" for f in report.get("failures", [])]
    return "\n".join(lines) + "\n"


def main(paths: list[str]) -> int:
    if not paths:
        print(__doc__, file=sys.stderr)
        return 2
    print(render([Path(p) for p in paths]), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
