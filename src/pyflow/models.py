from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from pyflow.errors import WorkflowValidationError
from pyflow.graph import compute_layers

TaskFunction = Callable[[Mapping[str, Any], Mapping[str, Any]], Any]


@dataclass(frozen=True)
class Task:
    """Zadanie: nazwa, funkcja function(inputs, params) i zależności."""

    name: str
    function: TaskFunction
    dependencies: frozenset[str] = frozenset()
    params: Mapping[str, Any] = field(default_factory=dict)
    description: str = ""
    retries: int = 0
    timeout: float | None = None

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise WorkflowValidationError("Nazwa zadania nie może być pusta")

        if isinstance(self.retries, bool) or not isinstance(self.retries, int) or self.retries < 0:
            raise WorkflowValidationError(
                f"retries zadania '{self.name}' musi być liczbą całkowitą >= 0, dostano: {self.retries!r}"
            )
        if self.timeout is not None and (
            isinstance(self.timeout, bool)
            or not isinstance(self.timeout, (int, float))
            or not (math.isfinite(self.timeout) and self.timeout > 0)
        ):
            raise WorkflowValidationError(
                f"timeout zadania '{self.name}' musi być skończoną liczbą > 0 lub None, dostano: {self.timeout!r}"
            )

        deps = frozenset(self.dependencies)
        if self.name in deps:
            raise WorkflowValidationError(
                f"Zadanie '{self.name}' nie może zależeć od samego siebie"
            )

        object.__setattr__(self, "dependencies", deps)
        object.__setattr__(self, "params", MappingProxyType(dict(self.params)))


class Workflow:
    """Zbiór zadań przechowywanych po nazwie."""

    def __init__(self) -> None:
        self._tasks: dict[str, Task] = {}

    @property
    def tasks(self) -> Mapping[str, Task]:
        return MappingProxyType(self._tasks)

    def add_task(self, task: Task) -> None:
        if task.name in self._tasks:
            raise WorkflowValidationError(f"Duplikat nazwy zadania: '{task.name}'")
        self._tasks[task.name] = task

    def validate(self) -> None:
        for name in sorted(self._tasks):
            missing = sorted(
                d for d in self._tasks[name].dependencies if d not in self._tasks
            )
            if missing:
                raise WorkflowValidationError(
                    f"Zadanie '{name}' zależy od niezarejestrowanych zadań: {missing}"
                )
        compute_layers({n: t.dependencies for n, t in self._tasks.items()})