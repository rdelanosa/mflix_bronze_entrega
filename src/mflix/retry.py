"""Retry com backoff exponencial + jitter (R2: resiliência a falhas de rede da origem)."""
from __future__ import annotations

import logging
import random
import time
from typing import Callable, Tuple, Type, TypeVar

T = TypeVar("T")
log = logging.getLogger("mflix.retry")


def compute_delay(attempt: int, base_delay: float, max_delay: float, jitter: float = 0.25,
                  rng: Callable[[], float] = random.random) -> float:
    """Atraso (s) antes da tentativa `attempt` (1-based): base * 2^(attempt-1), limitado por max_delay."""
    raw = min(max_delay, base_delay * (2 ** (attempt - 1)))
    spread = raw * jitter * (rng() * 2 - 1)  # +-jitter
    return max(0.0, raw + spread)


def retry_call(fn: Callable[[], T], *, attempts: int, base_delay: float, max_delay: float,
               retry_on: Tuple[Type[BaseException], ...], sleep: Callable[[float], None] = time.sleep,
               description: str = "operação") -> T:
    """Executa `fn`; em exceções de `retry_on` espera (backoff) e tenta de novo até `attempts` vezes."""
    last: BaseException | None = None
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except retry_on as exc:  # noqa: PERF203
            last = exc
            if attempt >= attempts:
                break
            delay = compute_delay(attempt, base_delay, max_delay)
            log.warning("%s falhou (tentativa %d/%d): %s. Nova tentativa em %.1fs",
                        description, attempt, attempts, type(exc).__name__, delay)
            sleep(delay)
    assert last is not None
    raise last
