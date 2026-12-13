"""OpenTelemetry tracing.

Off unless `otel.endpoint` is set in the config. When on:
- FastAPI instrumentation makes a server span per request, and continues the
  trace if the agent sent a `traceparent` header.
- httpx instrumentation makes a client span per call to a tool server, and
  forwards `traceparent`, so the trace continues into the tool server.
- Redis instrumentation makes a span per Redis command.
- The gateway adds its own spans for its steps (see app.py and upstream.py).

Spans are exported over OTLP/HTTP, which Jaeger and Phoenix both accept.
"""

from __future__ import annotations

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from .config import OtelConfig

# Attribute names for the gateway's own data.
AGENT = "tollgate.agent"
TOOL = "tollgate.tool"
OUTCOME = "tollgate.outcome"
REQUEST_ID = "tollgate.request_id"
UPSTREAM = "tollgate.upstream"
REPLICA = "tollgate.replica"
BREAKER_STATE = "tollgate.breaker_state"
MAYBE_EXECUTED = "tollgate.maybe_executed"


def provider_from_config(otel: OtelConfig) -> TracerProvider | None:
    """A provider that exports to `otel.endpoint`, or None when tracing is off."""
    if not otel.endpoint:
        return None
    provider = TracerProvider(resource=Resource.create({"service.name": otel.service_name}))
    exporter = OTLPSpanExporter(endpoint=f"{otel.endpoint.rstrip('/')}/v1/traces")
    provider.add_span_processor(BatchSpanProcessor(exporter))  # exports in the background
    return provider


def tracer_for(provider: TracerProvider | None) -> trace.Tracer:
    """The gateway's tracer. With no provider, spans cost almost nothing."""
    if provider is None:
        return trace.NoOpTracer()
    return provider.get_tracer("tollgate")
