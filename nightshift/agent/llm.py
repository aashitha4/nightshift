"""Model clients. Production: any OpenAI-compatible server (llama.cpp's llama-server, vLLM) with JSON-schema
guided decoding, so a small model cannot return a malformed answer. Tests: a scripted model."""

from __future__ import annotations

import json
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx


@dataclass
class LLMResult:
    text: str
    parsed: Any
    model: str
    input_tokens: int = 0
    output_tokens: int = 0
    latency_s: float = 0.0
    attempts: int = 1


class LLMError(RuntimeError):
    def __init__(self, kind: str, message: str):
        super().__init__(f"{kind}: {message}")
        self.kind = kind          # transient | invalid_output | budget | unavailable


class ChatModel(Protocol):
    name: str

    def complete(self, messages: list[dict[str, str]], *, schema: dict[str, Any], schema_name: str,
                 max_tokens: int) -> LLMResult: ...


class OpenAICompatible:
    """POST /v1/chat/completions with response_format json_schema. Retries only transient failures (timeouts,
    connection errors, 5xx), with exponential backoff and full jitter."""

    def __init__(self, base_url: str, model: str, *, api_key: str | None = None, timeout_s: float = 600,
                 temperature: float = 0.2, retries: int = 2, thinking: bool = False, seed: int | None = None,
                 client: httpx.Client | None = None, sleep: Callable[[float], None] = time.sleep):
        self.base_url, self.name = base_url.rstrip("/"), model
        self.temperature, self.retries, self.thinking, self.sleep = temperature, retries, thinking, sleep
        self.seed = seed
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self.client = client or httpx.Client(timeout=timeout_s, headers=headers)

    def complete(self, messages: list[dict[str, str]], *, schema: dict[str, Any], schema_name: str,
                 max_tokens: int) -> LLMResult:
        body = {"model": self.name, "messages": messages, "temperature": self.temperature, "max_tokens": max_tokens,
                "response_format": {"type": "json_schema",
                                    "json_schema": {"name": schema_name, "schema": schema, "strict": True}},
                # Qwen3's chat template: answer directly instead of writing a long hidden reasoning block.
                "chat_template_kwargs": {"enable_thinking": self.thinking}}
        if self.seed is not None:
            body["seed"] = self.seed
        last: Exception | None = None
        for attempt in range(1, self.retries + 2):
            t0 = time.perf_counter()
            try:
                r = self.client.post(f"{self.base_url}/v1/chat/completions", json=body)
                if r.status_code >= 500:
                    raise LLMError("transient", f"HTTP {r.status_code}")
                if r.status_code >= 400:
                    raise LLMError("invalid_output", f"HTTP {r.status_code}: {r.text[:200]}")
                data = r.json()
            except (httpx.TimeoutException, httpx.TransportError) as e:
                last = LLMError("transient", type(e).__name__)
            except LLMError as e:
                if e.kind != "transient":
                    raise
                last = e
            else:
                text = data["choices"][0]["message"].get("content") or ""
                usage = data.get("usage") or {}
                try:
                    parsed = json.loads(_strip_think(text))
                except json.JSONDecodeError as e:
                    raise LLMError("invalid_output", f"not JSON: {text[:120]!r}") from e
                return LLMResult(text=text, parsed=parsed, model=data.get("model") or self.name,
                                 input_tokens=int(usage.get("prompt_tokens", 0)),
                                 output_tokens=int(usage.get("completion_tokens", 0)),
                                 latency_s=time.perf_counter() - t0, attempts=attempt)
            if attempt <= self.retries:
                self.sleep(random.uniform(0, min(30.0, 2.0 ** attempt)))
        raise last or LLMError("unavailable", "no response")


def _strip_think(text: str) -> str:
    """Drop a leading <think>...</think> block if a template emitted one anyway."""
    t = text.strip()
    if t.startswith("<think>") and "</think>" in t:
        t = t.split("</think>", 1)[1]
    return t.strip()


@dataclass
class ScriptedModel:
    """For tests: answers each schema name with a function of the prompt."""
    answers: dict[str, Callable[[list[dict[str, str]]], Any]]
    name: str = "scripted"
    calls: list[tuple[str, list[dict[str, str]]]] = field(default_factory=list)

    def complete(self, messages: list[dict[str, str]], *, schema: dict[str, Any], schema_name: str,
                 max_tokens: int) -> LLMResult:
        self.calls.append((schema_name, messages))
        parsed = self.answers[schema_name](messages)
        text = json.dumps(parsed)
        return LLMResult(text=text, parsed=parsed, model=self.name,
                         input_tokens=sum(len(m["content"]) for m in messages) // 4, output_tokens=len(text) // 4)
