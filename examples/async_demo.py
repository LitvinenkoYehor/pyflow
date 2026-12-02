"""Demo Lab 3: równoległe zadania, retry i timeout (bez sieci)."""
from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from typing import Any

from pyflow import ExponentialBackoff, Task, Workflow, async_run, format_report

attempts_of_flaky = 0


async def extract(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> list[int]:
    await asyncio.sleep(0.05)
    return [1, 2, 3]


async def flaky_clean(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> list[int]:
    """Zawodzi przy pierwszej próbie, przy drugiej działa."""
    global attempts_of_flaky
    attempts_of_flaky += 1
    if attempts_of_flaky == 1:
        raise ConnectionError("chwilowy błąd")
    await asyncio.sleep(0.05)
    return [x * 10 for x in inputs["extract"]]


def slow_sync_clean(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> list[int]:
    time.sleep(0.2)
    return [x + 1 for x in inputs["extract"]]


def report(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> dict[str, Any]:
    return {"a": inputs["flaky_clean"], "b": inputs["slow_sync_clean"]}


def build_workflow() -> Workflow:
    wf = Workflow()
    wf.add_task(Task("extract", extract))
    wf.add_task(Task("flaky_clean", flaky_clean, frozenset({"extract"}), retries=2, timeout=1.0))
    wf.add_task(Task("slow_sync_clean", slow_sync_clean, frozenset({"extract"}), timeout=2.0))
    wf.add_task(Task("report", report, frozenset({"flaky_clean", "slow_sync_clean"})))
    return wf


def main() -> None:
    result = asyncio.run(
        async_run(build_workflow(), max_concurrency=2, retry_policy=ExponentialBackoff(0.05))
    )
    print(format_report(result))
    print(result.outputs["report"])


if __name__ == "__main__":
    main()