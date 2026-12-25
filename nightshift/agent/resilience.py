"""Keeping an investigation alive while the things it depends on fail.

Error kinds: transient (retried), dead_source (its circuit is open; skipped), invalid (a bad call; never retried),
budget (a cap was reached). The agent works with what is left and says what was missing.
"""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable
from typing import Any

from .llm import ChatModel, LLMError, LLMResult
from .toolbox import Toolbox, ToolFailure

# The backend each tool cannot work without. The rest need none (the alert, runbooks, the metric list).
SOURCE_OF = {"query_metric": "metrics", "top_anomalies": "metrics", "service_graph": "traces",
             "trace_critical_path": "traces", "error_traces": "traces", "search_logs": "logs", "log_patterns": "logs",
             "recent_changes": "events"}


class Breaker:
    """Opens after `threshold` failures in a row; after `cooldown_s` lets one trial call through."""

    def __init__(self, threshold: int = 3, cooldown_s: float = 60.0, clock: Callable[[], float] = time.monotonic):
        self.threshold, self.cooldown_s, self.clock = threshold, cooldown_s, clock
        self.failures, self.opened_at, self.trips = 0, None, 0
        self._lock = threading.Lock()

    def allow(self) -> bool:
        with self._lock:
            if self.opened_at is None:
                return True
            if self.clock() - self.opened_at >= self.cooldown_s:
                self.opened_at = self.clock()        # one trial; the others keep waiting
                return True
            return False

    def record(self, ok: bool) -> None:
        with self._lock:
            if ok:
                self.failures, self.opened_at = 0, None
                return
            self.failures += 1
            if self.failures >= self.threshold:
                self.trips += self.opened_at is None
                self.opened_at = self.clock()


def _backoff(attempt: int, base_s: float = 0.5, cap_s: float = 8.0) -> float:
    return random.uniform(0, min(cap_s, base_s * 2 ** attempt))      # exponential, full jitter


class ResilientToolbox:
    """Retries transient tool failures and stops calling a backend that keeps failing."""

    def __init__(self, inner: Toolbox, *, retries: int = 2, breaker: Callable[[], Breaker] = Breaker,
                 sleep: Callable[[float], None] = time.sleep):
        self.inner, self.retries, self.sleep = inner, retries, sleep
        self.breakers = {s: breaker() for s in sorted(set(SOURCE_OF.values()))}
        self.retried = 0

    def call(self, tool: str, **args: Any) -> Any:
        source = SOURCE_OF.get(tool)
        br = self.breakers[source] if source else None
        for attempt in range(self.retries + 1):
            if br is not None and not br.allow():
                raise ToolFailure(f"{tool}: the {source} backend is down (circuit open)", kind="dead_source")
            try:
                out = self.inner.call(tool, **args)
            except ToolFailure as e:
                if e.kind != "transient":
                    raise
                if br is not None:
                    br.record(False)
                if attempt == self.retries:
                    raise
                self.retried += 1
                self.sleep(_backoff(attempt))
            else:
                if br is not None:
                    br.record(True)
                return out
        raise AssertionError("unreachable")

    def report(self) -> dict[str, Any]:
        return {"retries": self.retried, "circuits_opened": sorted(s for s, b in self.breakers.items() if b.trips)}


class FallbackModel:
    """Tries each model in turn (GPU server, then CPU server); the agent's own last resort is the rule baseline."""

    def __init__(self, models: list[ChatModel], breaker: Callable[[], Breaker] = Breaker):
        if not models:
            raise ValueError("at least one model")
        self.models, self.name = models, models[0].name
        self.breakers = [breaker() for _ in models]

    def complete(self, messages: list[dict[str, str]], *, schema: dict[str, Any], schema_name: str,
                 max_tokens: int) -> LLMResult:
        last: LLMError = LLMError("unavailable", "every model's circuit is open")
        for model, br in zip(self.models, self.breakers, strict=True):
            if not br.allow():
                continue
            try:
                res = model.complete(messages, schema=schema, schema_name=schema_name, max_tokens=max_tokens)
            except LLMError as e:
                last = e
                br.record(e.kind not in ("transient", "unavailable"))
            else:
                br.record(True)
                return res
        raise last
