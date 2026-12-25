"""How the agent reaches obs-mcp's tools: over MCP (Streamable HTTP with a bearer token), or in process for tests.
Both return the same parsed JSON, signed evidence included, and record every call."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from typing import Any, Protocol

from ..evidence import Signer, canonical
from ..replay.tools import SOURCE_DOWN, ObsTools, ToolError


class ToolFailure(RuntimeError):
    """A tool call that returned an error. kind: invalid (bad arguments, unknown tool, refused), transient (the
    backend or the connection failed), dead_source (not tried, its circuit is open) or budget."""

    def __init__(self, message: str, kind: str | None = None):
        super().__init__(message)
        self.kind = kind or ("transient" if SOURCE_DOWN in message else "invalid")


class Toolbox(Protocol):
    def call(self, tool: str, **args: Any) -> Any: ...


class LocalToolbox:
    """ObsTools in this process, signed for one tenant exactly as obs-mcp would sign them."""

    def __init__(self, tools: ObsTools, signer: Signer, tenant: str):
        self.tools, self.signer, self.tenant = tools, signer, tenant

    def call(self, tool: str, **args: Any) -> Any:
        try:
            result = self.tools.call(tool, **args)
        except (ToolError, TypeError) as e:
            raise ToolFailure(str(e)) from None
        return json.loads(canonical(self.signer.sign_tree(self.tenant, result)))


class McpToolbox:
    """One MCP session held open on a background event loop; call() is safe from several threads.

    The session is entered and exited by one long-lived task (anyio requires both in the same task); calls run as
    their own tasks on the same loop."""

    def __init__(self, url: str, token: str | Callable[[], str]):
        self.url, self._token = url, token
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        self._opened: Future[Any] = Future()
        self._owner = asyncio.run_coroutine_threadsafe(self._hold(), self._loop)
        self._client = self._opened.result(timeout=60)

    async def _hold(self) -> None:
        import httpx2
        from mcp import Client

        token = self._token() if callable(self._token) else self._token

        class Bearer(httpx2.Auth):
            def auth_flow(self, request):
                request.headers["Authorization"] = f"Bearer {token}"
                yield request

        self._closing = asyncio.Event()
        try:
            async with Client(self.url, auth=Bearer()) as client:
                self._opened.set_result(client)
                await self._closing.wait()
        except BaseException as e:
            if not self._opened.done():
                self._opened.set_exception(e)
            raise

    async def _call(self, tool: str, args: dict[str, Any]) -> Any:
        import anyio
        import httpx2
        try:
            r = await self._client.call_tool(tool, args)
        except (httpx2.HTTPError, anyio.ClosedResourceError, anyio.BrokenResourceError, OSError) as e:
            raise ToolFailure(f"{tool}: {type(e).__name__}", kind="transient") from e
        text = r.content[0].text if r.content else ""
        if r.is_error:
            raise ToolFailure(text[:300])
        return json.loads(text) if text else None

    def call(self, tool: str, **args: Any) -> Any:
        fut = asyncio.run_coroutine_threadsafe(self._call(tool, {k: v for k, v in args.items() if v is not None}),
                                               self._loop)
        try:
            return fut.result(timeout=600)
        except TimeoutError:
            fut.cancel()
            raise ToolFailure(f"{tool}: no answer in 600 s", kind="transient") from None

    def close(self) -> None:
        try:
            self._loop.call_soon_threadsafe(self._closing.set)
            self._owner.result(timeout=30)
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=5)


class RecordingToolbox:
    """Wraps a toolbox: keeps a log of calls (tool, args, ms, ok, evidence ids) and enforces a call budget."""

    def __init__(self, inner: Toolbox, max_calls: int = 40, on_call: Callable[[dict[str, Any]], None] | None = None):
        self.inner, self.max_calls, self.on_call = inner, max_calls, on_call
        self.log: list[dict[str, Any]] = []
        self.evidence: dict[str, dict[str, Any]] = {}      # every evidence item served in this run, by id
        self._lock = threading.Lock()

    def call(self, tool: str, **args: Any) -> Any:
        from ..evidence import collect

        with self._lock:
            if len(self.log) >= self.max_calls:
                raise ToolFailure(f"tool-call budget of {self.max_calls} used up", kind="budget")
            entry: dict[str, Any] = {"n": len(self.log) + 1, "tool": tool, "args": args}
            self.log.append(entry)
        t0 = time.perf_counter()
        try:
            out = self.inner.call(tool, **args)
        except Exception as e:
            entry.update(ok=False, error=str(e)[:300], ms=round((time.perf_counter() - t0) * 1000, 1))
            if self.on_call:
                self.on_call(entry)
            raise
        found = collect(out)
        with self._lock:
            self.evidence.update({e["id"]: e for e in found})
        entry.update(ok=True, ms=round((time.perf_counter() - t0) * 1000, 1), evidence=[e["id"] for e in found])
        if self.on_call:
            self.on_call(entry)
        return out
