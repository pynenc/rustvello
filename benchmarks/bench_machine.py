"""What the benchmark records about the machine, and whether it is quiet enough. Linux and macOS.

Nothing here names the machine: no host name, user name or path is collected.
"""

from __future__ import annotations

import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import psutil

RAM_FILE_SYSTEMS = {"tmpfs", "ramfs", "devtmpfs"}


def output(*command: str) -> str:
    """Standard output of a command, or "" when it is missing or fails."""
    try:
        done = subprocess.run(command, capture_output=True, text=True, check=False, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return done.stdout.strip() if done.returncode == 0 else ""


def cpu_model() -> str:
    if sys.platform == "darwin":
        return output("sysctl", "-n", "machdep.cpu.brand_string")
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    for line in output("lscpu").splitlines():  # ARM kernels have no "model name"
        if line.startswith("Model name"):
            return line.split(":", 1)[1].strip()
    return "unknown"


def linux_details() -> dict[str, str]:
    details = {}
    try:
        release = dict(line.split("=", 1) for line in Path("/etc/os-release").read_text().splitlines() if "=" in line)
        details["os"] = release.get("PRETTY_NAME", "").strip('"')
    except OSError:
        pass
    try:
        governor = Path("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor").read_text().strip()
        details["cpu_governor"] = governor
    except OSError:
        pass  # virtual machines usually have none
    # Prints "none" and exits with 1 on real hardware.
    try:
        virt = subprocess.run(["systemd-detect-virt"], capture_output=True, text=True, check=False).stdout.strip()
        details["virtualization"] = virt or "unknown"
    except OSError:
        pass
    return details


def machine() -> dict[str, Any]:
    return {
        "platform": platform.platform(),
        "kernel": f"{platform.system()} {platform.release()}",
        "machine": platform.machine(),
        "cpu": cpu_model(),
        "cpus": os.cpu_count(),
        "physical_cores": psutil.cpu_count(logical=False),
        "memory_gb": round(psutil.virtual_memory().total / 1e9, 1),
        "python": platform.python_version(),
        **(linux_details() if sys.platform.startswith("linux") else {}),
        "load_average_at_start": load_average(),
    }


def load_average() -> list[float]:
    return [round(x, 2) for x in os.getloadavg()]


def reading(seconds: float = 5.0) -> dict[str, Any]:
    """How busy the machine is right now: CPU use over ``seconds``, load average, free memory."""
    t = psutil.cpu_times_percent(interval=seconds)
    iowait = getattr(t, "iowait", 0.0)  # Linux only; the CPU is free while it waits
    return {
        "cpu_busy_percent": round(max(0.0, 100 - t.idle - iowait), 1),
        "cpu_iowait_percent": round(iowait, 1),
        "cpu_steal_percent": round(getattr(t, "steal", 0.0), 1),  # taken by other virtual machines
        "load_average": load_average(),
        "memory_available_gb": round(psutil.virtual_memory().available / 1e9, 1),
    }


def busy_reasons(now: dict[str, Any], max_cpu_percent: float, *, check_load: bool) -> list[str]:
    """Why the machine is too busy to measure on; empty when it is quiet."""
    reasons = []
    if now["cpu_busy_percent"] > max_cpu_percent:
        reasons.append(f"CPU {now['cpu_busy_percent']}% busy (limit {max_cpu_percent:g}%)")
    if now["cpu_iowait_percent"] > max_cpu_percent:
        reasons.append(f"CPU {now['cpu_iowait_percent']}% waiting for disks (limit {max_cpu_percent:g}%)")
    if check_load:
        limit = 0.5 + (os.cpu_count() or 1) * max_cpu_percent / 100
        if now["load_average"][0] > limit:
            reasons.append(f"1-minute load average {now['load_average'][0]} (limit {limit:.1f})")
    return reasons


def file_system(path: Path) -> str:
    """Type of the file system that holds ``path``, such as ext4, xfs, apfs or tmpfs."""
    path = path.resolve()
    best = ("", "unknown")
    for part in psutil.disk_partitions(all=True):
        mount = Path(part.mountpoint)
        if (path == mount or mount in path.parents) and len(part.mountpoint) >= len(best[0]):
            best = (part.mountpoint, part.fstype)
    return best[1]


def fsync_ms(directory: Path, writes: int = 200) -> float:
    """Median time to append 8 KB to a file in ``directory`` and fsync it."""
    target = directory / "fsync-probe"
    times = []
    try:
        with target.open("wb", buffering=0) as f:
            for _ in range(writes):
                started = time.perf_counter()
                f.write(b"\0" * 8192)
                os.fsync(f.fileno())
                times.append(time.perf_counter() - started)
    finally:
        target.unlink(missing_ok=True)
    return round(statistics.median(times) * 1000, 3)
