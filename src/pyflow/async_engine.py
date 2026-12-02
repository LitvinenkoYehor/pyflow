"""Asynchroniczny silnik wykonawczy: warstwy równolegle, limit, timeout, retry."""
from __future__ import annotations

import asyncio
import functools
import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping
from time import perf_counter
from types import MappingProxyType
from typing import Any

from pyflow.errors import TaskExecutionError
from pyflow.graph import execution_layers
from pyflow.models import Task, Workflow
from pyflow.results import RunResult, TaskState, TaskStatus
from pyflow.retry import ExponentialBackoff, RetryPolicy

SleepFunction = Callable[[float], Awaitable[None]]
DEFAULT_MAX_CONCURRENCY = 4

logger = logging.getLogger(__name__)


def is_async_callable(function: object) -> bool:
    """Czy ``function`` to funkcja asynchroniczna (wywołanie daje coroutine)?

    Obsługuje: ``async def``, ``functools.partial`` z ``async def`` oraz obiekty
    z ``async def __call__``. NIE da się tego wykryć dla zwykłego (sync)
    dekoratora, który owija ``async def`` i zwraca coroutine - taki przypadek
    łapie ``_call_once``: wynik awaitable jest po prostu oczekiwany.
    """
    while isinstance(function, functools.partial):
        function = function.func
    if inspect.iscoroutinefunction(function):
        return True
    return inspect.iscoroutinefunction(getattr(function, "__call__", None))


async def _call_once(task: Task, inputs: Mapping[str, Any]) -> Any:
    """Jedno wywołanie funkcji zadania, bez blokowania event loopa."""
    if is_async_callable(task.function):
        return await task.function(inputs, task.params)
    result = await asyncio.to_thread(task.function, inputs, task.params)
    if inspect.isawaitable(result):
        result = await result
    return result


async def _execute_with_retries(
    task: Task,
    inputs: Mapping[str, Any],
    state: TaskState,
    policy: RetryPolicy,
    sleep: SleepFunction,
) -> Any:
    """Próby + timeout + backoff. Po ostatniej nieudanej próbie rzuca jej błąd."""
    total_attempts = task.retries + 1
    for attempt in range(total_attempts):
        state.attempts = attempt + 1
        logger.debug("Zadanie '%s': próba %d/%d", task.name, attempt + 1, total_attempts)
        try:
            async with asyncio.timeout(task.timeout):
                return await _call_once(task, inputs)
        except Exception as exc:  # CancelledError to BaseException - tu nie wpada
            state.attempt_errors.append(exc)
            if attempt + 1 >= total_attempts:
                raise
            delay = policy.delay(attempt)
            logger.info(
                "Zadanie '%s': próba %d/%d nieudana (%s: %s), ponowienie za %.3f s",
                task.name, attempt + 1, total_attempts, type(exc).__name__, exc, delay,
            )
            await sleep(delay)
    raise AssertionError("nieosiągalne")


async def _run_task(
    task: Task,
    inputs: Mapping[str, Any],
    state: TaskState,
    outputs: dict[str, Any],
    semaphore: asyncio.Semaphore,
    policy: RetryPolicy,
    sleep: SleepFunction,
) -> None:
    async with semaphore:
        state.status = TaskStatus.RUNNING
        state.started_at = perf_counter()
        try:
            value = await _execute_with_retries(task, inputs, state, policy, sleep)
        except asyncio.CancelledError:
            state.finished_at = perf_counter()
            state.status = TaskStatus.CANCELLED
            raise
        except Exception as exc:
            state.finished_at = perf_counter()
            logger.info("Zadanie '%s': błąd po %d próbach", task.name, state.attempts)
            error = TaskExecutionError(task.name, exc, attempts=state.attempts)
            error.__cause__ = exc
            state.status = TaskStatus.FAILED
            state.error = error
        else:
            state.finished_at = perf_counter()
            outputs[task.name] = value
            state.status = TaskStatus.SUCCEEDED


async def async_run(
    workflow: Workflow,
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    *,
    retry_policy: RetryPolicy | None = None,
    sleep: SleepFunction | None = None,
    raise_on_failure: bool = False,
) -> RunResult:
    """Wykonaj workflow asynchronicznie, warstwa po warstwie.

    - zadania jednej warstwy startują równolegle, ale nie więcej niż
      ``max_concurrency`` naraz;
    - kolejna warstwa rusza dopiero po zakończeniu poprzedniej;
    - polityka błędów jak w ``run``: FAILED -> następniki SKIPPED, niezależne
      gałęzie są dokańczane;
    - ``retry_policy`` i ``sleep`` można wstrzyknąć (testy: zerowe opóźnienia).
    """
    if (
        isinstance(max_concurrency, bool)
        or not isinstance(max_concurrency, int)
        or max_concurrency < 1
    ):
        raise ValueError(f"max_concurrency musi być liczbą całkowitą >= 1, dostano: {max_concurrency!r}")

    layers = execution_layers(workflow)
    order = [name for layer in layers for name in layer]
    policy = retry_policy if retry_policy is not None else ExponentialBackoff()
    sleep_fn: SleepFunction = sleep if sleep is not None else asyncio.sleep

    states = {name: TaskState(name) for name in order}
    outputs: dict[str, Any] = {}
    semaphore = asyncio.Semaphore(max_concurrency)
    run_start = perf_counter()

    for layer in layers:
        runnable: list[tuple[Task, Mapping[str, Any]]] = []
        for name in layer:
            task = workflow.tasks[name]
            blocked = tuple(
                sorted(d for d in task.dependencies if states[d].status is not TaskStatus.SUCCEEDED)
            )
            if blocked:
                states[name].status = TaskStatus.SKIPPED
                states[name].skipped_because = blocked
                continue
            task_inputs = MappingProxyType({d: outputs[d] for d in sorted(task.dependencies)})
            runnable.append((task, task_inputs))

        async with asyncio.TaskGroup() as group:
            for task, inputs in runnable:
                group.create_task(
                    _run_task(task, inputs, states[task.name], outputs, semaphore, policy, sleep_fn),
                    name=f"pyflow:{task.name}",
                )

        if any(states[task.name].status is TaskStatus.CANCELLED for task, _ in runnable):
            raise asyncio.CancelledError(f"zadanie przerwane w warstwie {layer}")

    result = RunResult(
        outputs={name: outputs[name] for name in order if name in outputs},
        task_states=states,
        order=order,
        total_duration=perf_counter() - run_start,
    )
    if raise_on_failure:
        result.raise_for_failure()
    return result