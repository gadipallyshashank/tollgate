# Tollgate

A reliability- and security-focused gateway for [Model Context Protocol](https://modelcontextprotocol.io) (MCP) tool servers.

AI agents call tools (refund an order, query a database, send an email) through MCP servers. Tollgate sits between agents and those servers: agents connect to one endpoint, and Tollgate routes each call to the right server. The goal is to stop the failures that hurt most once tools have side effects: an outage when one server goes down, a refund that runs twice because the agent retried, a tool whose description was quietly changed to inject instructions.

New to the idea? [How Tollgate works](docs/how-tollgate-works.md) walks through one request and a double-refund example. [MCP gateway comparison](docs/mcp-gateway-comparison.md) covers the existing gateways and the gaps Tollgate targets.

> **Status: Milestone 1 (basic proxy).** Authentication, policy, rate limiting, failover, idempotency and pinning are designed but not built yet. See [Roadmap](#roadmap).

## What works today

- **One endpoint, many servers.** `POST /mcp` accepts MCP JSON-RPC requests. `tools/list` merges the tools of every configured server; `tools/call` routes to the right one.
- **Namespaced tools.** Tools appear as `<upstream>__<tool>`, for example `payments__refund_order`, so two servers can both have a tool called `search`.
- **Failure isolation.** If one server is down, `tools/list` still returns the other servers' tools and names the missing server in `_meta["tollgate/unavailableUpstreams"]`. A call to a down server returns JSON-RPC error `-32001` (upstream unavailable) instead of hanging.
- **Stateless MCP.** Targets MCP revision 2026-07-28, which has no sessions, so any number of gateway instances can run behind a plain load balancer. `initialize` is still answered for clients on older revisions.
- **Streamable HTTP upstreams.** Reads both plain JSON and Server-Sent Events responses from upstream servers.
- **Mock servers.** `orders` and `payments` mock MCP servers with deterministic state. The payments mock records every refund it executes, so duplicate side effects can be counted exactly.

## Quickstart

Requires Python 3.11 or later.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
cp config/gateway.example.yaml config/gateway.yaml
```

Start the two mock servers and the gateway, each in its own terminal:

```bash
python -m mock_servers orders --port 9001
python -m mock_servers payments --port 9002
python -m tollgate --config config/gateway.yaml --port 8080
```

List the tools, then issue a refund through the gateway:

```bash
curl -s localhost:8080/mcp -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'

curl -s localhost:8080/mcp -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"payments__refund_order","arguments":{"order_id":9281,"amount":49.99}}}'
# {"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"Refund of $49.99 issued for order 9281"}],"isError":false}}

curl -s localhost:9002/_state     # what the payments server actually did
# {"refunds":[{"order_id":9281,"amount":49.99}]}
```

## Configuration

```yaml
protocol_version: "2026-07-28"
separator: "__"
upstreams:
  - name: orders
    urls: ["http://127.0.0.1:9001/mcp"]
    timeout_s: 5
  - name: payments
    urls: ["http://127.0.0.1:9002/mcp"]   # extra URLs become replicas in Milestone 3
    timeout_s: 5
```

Upstream names must be unique and must not contain the separator. Only the first URL is used until replica failover lands.

## Tests

```bash
pytest
```

The tests run the gateway and the mock servers in one process, joined by an in-memory HTTP transport, so they need no ports or network. They cover tool aggregation and routing, unknown tools, error passthrough, a down upstream, notifications, parse errors and SSE parsing.

## Layout

```
src/tollgate/
  app.py        FastAPI app and the /mcp endpoint
  registry.py   merges tools from all upstreams, resolves namespaced names
  upstream.py   JSON-RPC client for one upstream (JSON and SSE responses)
  jsonrpc.py    JSON-RPC 2.0 helpers and error codes
  config.py     YAML config, validated with pydantic
mock_servers/   deterministic mock MCP servers (orders, payments)
config/         example gateway config
tests/          pytest suite
docs/           design notes
```

## Roadmap

1. **Basic proxy:** registry, JSON-RPC forwarding, mock servers, tests. *(done)*
2. **Access control:** JWT authentication, per-agent tool policy (also filters `tools/list`), rate limiting.
3. **Reliability:** replicas, circuit breakers, failover, idempotency keys.
4. **Integrity and visibility:** tool-definition pinning (hash drift blocks the tool), audit log, OpenTelemetry traces.
5. **Benchmarks:** p50/p99 latency overhead, throughput and failover time, plus an experiment that runs agents through Tollgate while a fault injector breaks the tool servers.

Benchmark numbers will be published here only after they have been measured.

## Stack

Python 3.11, FastAPI, httpx (async), pydantic, PyYAML, pytest. Planned: Redis (rate limits, idempotency), Postgres (audit log, tool pins), OpenTelemetry, Docker Compose, Locust or k6.
