"""Polityki ponawiania: jak długo czekać między kolejnymi próbami."""
from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from typing import Protocol


class RetryPolicy(Protocol):
    """Zwraca opóźnienie (w sekundach) po nieudanej próbie.

    ``attempt`` liczymy od 0: 0 = opóźnienie po pierwszej nieudanej próbie.
    """

    def delay(self, attempt: int) -> float: ...


def _check_non_negative(name: str, value: float) -> None:
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} musi być skończoną liczbą >= 0, dostano: {value!r}")


@dataclass(frozen=True)
class ExponentialBackoff:
    """base_delay * 2**attempt  (np. 0.1, 0.2, 0.4, ...)."""

    base_delay: float = 0.1

    def __post_init__(self) -> None:
        _check_non_negative("base_delay", self.base_delay)

    def delay(self, attempt: int) -> float:
        return float(self.base_delay * 2**attempt)


@dataclass(frozen=True)
class FixedDelay:
    """To samo opóźnienie po każdej nieudanej próbie."""

    seconds: float = 0.1

    def __post_init__(self) -> None:
        _check_non_negative("seconds", self.seconds)

    def delay(self, attempt: int) -> float:
        return self.seconds


@dataclass(frozen=True)
class JitterBackoff:
    """Wykładniczy backoff z "full jitter": losowo z [0, base_delay * 2**attempt].

    Generator losowy jest wstrzykiwany (``rng``), więc test może podać
    ``random.Random(seed)`` i dostać zawsze ten sam wynik.
    """

    base_delay: float = 0.1
    rng: random.Random = field(default_factory=random.Random, compare=False, repr=False)

    def __post_init__(self) -> None:
        _check_non_negative("base_delay", self.base_delay)

    def delay(self, attempt: int) -> float:
        return float(self.rng.uniform(0.0, self.base_delay * 2**attempt))