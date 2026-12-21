"""OpenTelemetry spans for every agent step, with the GenAI semantic conventions.

Each run collects its own spans in memory (they are stored with the run and drawn on the results site). When
OTEL_EXPORTER_OTLP_ENDPOINT is set (e.g. http://127.0.0.1:6006 for a local Arize Phoenix), the same spans are
also exported over OTLP/HTTP.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.trace import Status, StatusCode


class MemoryExporter(SpanExporter):
    def __init__(self) -> None:
        self.spans: list[ReadableSpan] = []

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        self.spans.extend(spans)
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        pass


def span_dict(s: ReadableSpan) -> dict[str, Any]:
    ctx = s.get_span_context()
    return {"name": s.name, "span_id": f"{ctx.span_id:016x}", "trace_id": f"{ctx.trace_id:032x}",
            "parent_id": f"{s.parent.span_id:016x}" if s.parent else None,
            "start_ns": s.start_time, "end_ns": s.end_time,
            "duration_ms": round(((s.end_time or 0) - (s.start_time or 0)) / 1e6, 2),
            "status": s.status.status_code.name, "attributes": {k: _jsonable(v) for k, v in s.attributes.items()}}


def _jsonable(v: Any) -> Any:
    return list(v) if isinstance(v, tuple) else v


class RunTracer:
    """A tracer whose spans for this run can be read back with .spans()."""

    def __init__(self, service: str = "nightshift-agent"):
        self.memory = MemoryExporter()
        self.provider = TracerProvider(resource=Resource.create({"service.name": service}))
        self.provider.add_span_processor(SimpleSpanProcessor(self.memory))
        endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
        if endpoint:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
            self.provider.add_span_processor(SimpleSpanProcessor(OTLPSpanExporter(
                endpoint=endpoint.rstrip("/") + "/v1/traces")))
        self.tracer = self.provider.get_tracer("nightshift.agent")

    @contextmanager
    def span(self, name: str, parent: trace.Span | None = None, **attributes: Any) -> Iterator[trace.Span]:
        ctx = trace.set_span_in_context(parent) if parent is not None else None
        with self.tracer.start_as_current_span(name, context=ctx) as sp:
            for k, v in attributes.items():
                if v is not None:
                    sp.set_attribute(k, v if isinstance(v, (str, int, float, bool)) else json.dumps(v))
            try:
                yield sp
            except Exception as exc:
                sp.set_status(Status(StatusCode.ERROR, str(exc)[:200]))
                raise

    def spans(self) -> list[dict[str, Any]]:
        self.provider.force_flush()
        return sorted((span_dict(s) for s in self.memory.spans), key=lambda d: (d["start_ns"] or 0, d["name"]))

    def shutdown(self) -> None:
        self.provider.shutdown()
