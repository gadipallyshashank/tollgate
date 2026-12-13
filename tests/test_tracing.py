"""Tracing: spans are captured in memory with OpenTelemetry's test exporter."""

from __future__ import annotations

import httpx
import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from mock_servers.server import create_mock_app, orders_server, payments_server
from tollgate.app import create_app
from tollgate.config import OtelConfig
from tollgate.tracing import provider_from_config

from .conftest import SECRET, FakeClock, RoutingTransport, auth_header, make_config, post_rpc
from .fakes import FakeAuditSink, FakePinStore

REFUND = {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 49.99}}
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
TRACEPARENT = f"00-{TRACE_ID}-00f067aa0ba902b7-01"


@pytest.fixture
def exporter():
    return InMemorySpanExporter()


@pytest.fixture
def transport():
    return RoutingTransport({"orders": create_mock_app(orders_server()),
                             "payments-a": create_mock_app(payments_server()),
                             "payments-b": create_mock_app(payments_server())})


@pytest.fixture
async def gw(transport, redis, exporter):
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))  # export each span as it ends
    config = make_config(upstreams=[
        {"name": "orders", "urls": ["http://orders/mcp"]},
        {"name": "payments", "urls": ["http://payments-a/mcp", "http://payments-b/mcp"],
         "breaker": {"failure_threshold": 1, "reset_timeout_s": 60}},
    ])
    app = create_app(config, SECRET, client=httpx.AsyncClient(transport=transport), clock=FakeClock(),
                     redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink(), tracer_provider=provider)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tollgate") as client:
        yield client


def by_name(exporter, prefix: str) -> list:
    return [s for s in exporter.get_finished_spans() if s.name.startswith(prefix)]


def server_span(exporter):
    [span] = [s for s in exporter.get_finished_spans() if s.name == "POST /mcp"]
    return span


async def test_request_span_carries_audit_fields(gw, exporter):
    resp = await post_rpc(gw, "tools/call", REFUND)
    attrs = server_span(exporter).attributes
    assert attrs["tollgate.request_id"] == resp.headers["X-Request-Id"]
    assert (attrs["tollgate.agent"], attrs["tollgate.tool"], attrs["tollgate.outcome"]) == \
        ("tester", "payments__refund_order", "ok")


async def test_gateway_steps_are_child_spans_of_the_request(gw, exporter):
    await post_rpc(gw, "tools/call", REFUND, idem_key="k")
    root = server_span(exporter)
    for name in ("tollgate.rate_limit", "tollgate.pin_check", "tollgate.idempotency_claim",
                 "tollgate.upstream tools/call"):
        [span] = by_name(exporter, name)
        assert span.context.trace_id == root.context.trace_id, name


async def test_failover_shows_both_attempts(gw, exporter, transport):
    await post_rpc(gw, "tools/list")  # while healthy, so the call itself meets the failure
    transport.down.add("payments-a")
    await post_rpc(gw, "tools/call", REFUND)
    [call] = by_name(exporter, "tollgate.upstream tools/call")
    attempts = sorted((s for s in by_name(exporter, "tollgate.attempt payments")
                       if s.parent.span_id == call.context.span_id), key=lambda s: s.start_time)
    assert [s.attributes["tollgate.replica"] for s in attempts] == [0, 1]
    assert attempts[0].status.status_code == StatusCode.ERROR
    assert attempts[0].attributes["tollgate.maybe_executed"] is False  # connection refused
    assert attempts[1].status.status_code != StatusCode.ERROR
    assert call.attributes["tollgate.replica"] == 1


async def test_open_breaker_is_an_event_not_an_attempt(gw, exporter, transport):
    transport.down.add("payments-a")
    await post_rpc(gw, "tools/call", REFUND)  # threshold 1: opens payments-a's breaker
    exporter.clear()
    await post_rpc(gw, "tools/call", REFUND)
    [call] = by_name(exporter, "tollgate.upstream tools/call")
    assert [e.name for e in call.events] == ["replica skipped: circuit open"]
    assert [s.attributes["tollgate.replica"] for s in by_name(exporter, "tollgate.attempt")] == [1]


async def test_agent_traceparent_is_continued_and_forwarded_to_the_tool_server(gw, exporter, transport):
    headers = {**auth_header(), "traceparent": TRACEPARENT}
    await gw.post("/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": REFUND})
    assert format(server_span(exporter).context.trace_id, "032x") == TRACE_ID  # same trace as the agent
    forwarded = transport.headers["payments-a"][-1]["traceparent"]
    assert forwarded.split("-")[1] == TRACE_ID                                 # the tool server joins it too


def test_tracing_is_off_without_an_endpoint():
    assert provider_from_config(OtelConfig()) is None
    assert provider_from_config(OtelConfig(endpoint="http://127.0.0.1:4318")) is not None
