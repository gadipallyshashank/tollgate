# Tollgate

A reliability- and security-focused gateway for [Model Context Protocol](https://modelcontextprotocol.io) (MCP) tool servers.

AI agents call tools (refund an order, query a database, send an email) through MCP servers. Tollgate sits between agents and those servers: agents connect to one endpoint, and Tollgate routes each call to the right server. The goal is to stop the failures that hurt most once tools have side effects: an outage when one server goes down, a refund that runs twice because the agent retried, a tool whose description was quietly changed to inject instructions.

New to the idea? [How Tollgate works](docs/how-tollgate-works.md) walks through one request and a double-refund example. [MCP gateway comparison](docs/mcp-gateway-comparison.md) covers the existing gateways and the gaps Tollgate targets.

> **Status: Milestone 3 (reliability) done.** Tool-definition pinning, the audit log and tracing (Milestone 4) are designed but not built yet. See [Roadmap](#roadmap).

## What works today

- **One endpoint, many servers.** `POST /mcp` accepts MCP JSON-RPC requests. `tools/list` merges the tools of every configured server; `tools/call` routes to the right one.
- **Namespaced tools.** Tools appear as `<upstream>__<tool>`, for example `payments__refund_order`, so two servers can both have a tool called `search`.
- **Failure isolation.** If one server is down, `tools/list` still returns the other servers' tools and names the missing server in `_meta["tollgate/unavailableUpstreams"]`. A call to a down server returns JSON-RPC error `-32001` (upstream unavailable) instead of hanging.
- **Stateless MCP.** Targets MCP revision 2026-07-28, which has no sessions, so any number of gateway instances can run behind a plain load balancer. `initialize` is still answered for clients on older revisions.
- **Streamable HTTP upstreams.** Reads both plain JSON and Server-Sent Events responses from upstream servers.
- **Authentication.** Every `/mcp` request needs a JWT (`Authorization: Bearer ...`), signed with HS256 and checked for signature, expiry, issuer and audience. The token's `sub` claim is the agent id. Missing or invalid tokens get HTTP 401 before the request body is even read.
- **Per-agent tool policy.** Each agent has an allow list of tool name patterns (`orders__*`). `tools/list` only shows an agent the tools it may use, and a call to any other tool gets the same "Unknown tool" error as a tool that doesn't exist, so agents can't probe for hidden tools. Agents not in the config can use nothing.
- **Rate limiting.** An optional token bucket per agent (`per_minute`, `burst`) on `tools/call`. Over the limit, the gateway returns HTTP 429 with a `Retry-After` header, and the call never reaches the tool server. Buckets live in Redis and are updated by one Lua script, so the limit holds across every gateway instance and two instances can't both take the last token.
- **Idempotency keys.** Send `Idempotency-Key: <key>` with a `tools/call`, and a retry with the same key gets the saved response instead of running the tool again, even through a different gateway instance. The key is claimed with Redis `SET NX`, so two requests racing with one key can't both run it. If the call may have run but the outcome is unknown (a timeout), that error is saved too, so a retry can't run it a second time. If the call certainly never arrived, the key is released and a retry can run it. Reusing a key for different arguments is refused. Keys are scoped per agent and kept for 24 hours.
- **Replicas and circuit breakers.** Each upstream can list several replica URLs, tried in order. Each replica has its own circuit breaker: after a number of failures in a row it opens, and calls skip that replica until a trial call after the reset timeout succeeds.
- **Failover that won't run a side effect twice.** If the connection is refused, the request never arrived, so the call moves to the next replica. After a timeout or a 5xx the tool may already have run, so only read-only or idempotent tools move on. Calls to other tools return "outcome unknown" (-32004) instead of risking a double refund. Tollgate reads `readOnlyHint` and `idempotentHint` from each server's tool definitions, and the config can override them. See [When failover is safe](docs/how-tollgate-works.md#when-failover-is-safe).
- **Mock servers.** `orders` and `payments` mock MCP servers with deterministic state. The payments mock records every refund it executes, so duplicate side effects can be counted exactly. `POST /_faults` switches a mock between `ok`, `fail` (HTTP 503) and `slow` (does the work, then answers late), for testing failover.

## Quickstart

Requires Python 3.11 or later.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
cp config/gateway.example.yaml config/gateway.yaml
docker compose up -d redis         # rate limits and idempotency keys live in Redis
export TOLLGATE_JWT_SECRET=$(python -c "import secrets; print(secrets.token_urlsafe(48))")
# Windows PowerShell: $env:TOLLGATE_JWT_SECRET = python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Use the same secret in every terminal below.

Start the two mock servers and the gateway, each in its own terminal:

```bash
python -m mock_servers orders --port 9001
python -m mock_servers payments --port 9002
python -m tollgate --config config/gateway.yaml --port 8080
```

Make a test token for an agent from the config, then list its tools and issue a refund:

```bash
TOKEN=$(python -m tollgate.tokens support-bot)

curl -s localhost:8080/mcp -H 'Content-Type: application/json' -H "Authorization: Bearer $TOKEN" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'

curl -s localhost:8080/mcp -H 'Content-Type: application/json' -H "Authorization: Bearer $TOKEN" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"payments__refund_order","arguments":{"order_id":9281,"amount":49.99}}}'
# {"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"Refund of $49.99 issued for order 9281"}],"isError":false}}

curl -s localhost:9002/_state     # what the payments server actually did
# {"refunds":[{"order_id":9281,"amount":49.99}]}
```

What the access controls look like:

```bash
# No token
curl -s localhost:8080/mcp -H 'Content-Type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
# HTTP 401: {"jsonrpc":"2.0","id":null,"error":{"code":-32002,"message":"Unauthorized"}}

# readonly-bot may only use orders__* tools
RO=$(python -m tollgate.tokens readonly-bot)
curl -s localhost:8080/mcp -H 'Content-Type: application/json' -H "Authorization: Bearer $RO" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"payments__refund_order","arguments":{"order_id":9281,"amount":49.99}}}'
# {"jsonrpc":"2.0","id":2,"error":{"code":-32602,"message":"Unknown tool: payments__refund_order"}}

# support-bot is limited to 20 calls/minute with a burst of 5: the 6th quick call gets
# HTTP 429 with "Retry-After: 3" and error code -32003.
```

Retrying with an idempotency key:

```bash
for i in 1 2; do
  curl -s localhost:8080/mcp -H 'Content-Type: application/json' -H "Authorization: Bearer $TOKEN" \
    -H 'Idempotency-Key: refund-9281' \
    -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"payments__refund_order","arguments":{"order_id":9281,"amount":49.99}}}'
done
# Both calls print the same result, but the payments server ran the refund once.
```

## Configuration

```yaml
protocol_version: "2026-07-28"
separator: "__"
upstreams:
  - name: orders
    urls: ["http://127.0.0.1:9001/mcp", "http://127.0.0.1:9011/mcp"]   # replicas, tried in order
    timeout_s: 5
  - name: payments
    urls: ["http://127.0.0.1:9002/mcp", "http://127.0.0.1:9012/mcp"]
    timeout_s: 5
    breaker: { failure_threshold: 5, reset_timeout_s: 10 }   # these are the defaults
    retry_safe: { refund_order: false }   # optional: override the server's hints per tool

auth:                       # expected JWT claims; the secret comes from TOLLGATE_JWT_SECRET
  issuer: tollgate-dev
  audience: tollgate

agents:                     # agent id = the token's "sub"; unlisted agents can use nothing
  support-bot:
    allow: ["orders__*", "payments__refund_order"]
    rate_limit: { per_minute: 20, burst: 5 }
  readonly-bot:
    allow: ["orders__*"]    # no rate_limit: not limited
```

```yaml
redis_url: "redis://127.0.0.1:6379/0"   # the default
idempotency_ttl_s: 86400                # how long saved responses are kept (the default)
```

Upstream names must be unique and must not contain the separator. The secret must be at least 32 bytes, and the gateway refuses to start without one. The gateway also checks Redis at startup and won't start without it. If Redis goes down while it runs, `tools/call` fails closed (-32005): without Redis it can't keep rate limits or idempotency promises.

### Error codes

| Situation | HTTP | JSON-RPC code |
|---|---|---|
| Missing or invalid token | 401 | -32002 |
| Tool not allowed, or doesn't exist | 200 | -32602 (Unknown tool) |
| Over the rate limit | 429 + `Retry-After` | -32003 |
| No replica reachable (the tool didn't run; safe to retry) | 200 | -32001 |
| Failed after the request was sent (the tool may have run) | 200 | -32004 |
| Redis unavailable (fails closed) | 200 | -32005 |
| Another request with this `Idempotency-Key` is still running | 200 | -32006 |
| `Idempotency-Key` already used for a different call | 200 | -32007 |

## Tests

```bash
pytest
```

The tests run the gateway and the mock servers in one process, joined by an in-memory HTTP transport, so they need no ports or network. They cover routing, error handling and a down upstream; authentication (expired, wrongly signed, `alg: none` and other bad tokens); tool policy; the circuit breaker, with a fake clock so those tests never sleep; failover with slow, failing and unreachable replicas; rate limiting and idempotency keys (including concurrent retries and a key shared across two gateway instances); and Redis going down. Tests also check what the tool server actually did, for example that a retried refund ran once.

Redis-backed tests use [fakeredis](https://github.com/cunla/fakeredis-py), so `pytest` needs no Docker. `tests/test_redis_integration.py` repeats the key checks against a real Redis when one is running (`docker compose up -d redis`) and skips itself otherwise.

## Layout

```
src/tollgate/
  app.py        FastAPI app and the /mcp endpoint
  auth.py       JWT verification
  policy.py     per-agent tool allow lists
  ratelimit.py  per-agent token buckets
  tokens.py     makes test tokens (python -m tollgate.tokens <agent>)
  registry.py   merges tools from all upstreams, resolves namespaced names
  upstream.py   JSON-RPC client for one upstream: replicas, failover, JSON and SSE
  breaker.py    circuit breaker for one replica
  idempotency.py  idempotency keys in Redis
  jsonrpc.py    JSON-RPC 2.0 helpers and error codes
  config.py     YAML config, validated with pydantic
mock_servers/   deterministic mock MCP servers (orders, payments)
config/         example gateway config
tests/          pytest suite
docs/           design notes
```

## Roadmap

1. **Basic proxy:** registry, JSON-RPC forwarding, mock servers, tests. *(done)*
2. **Access control:** JWT authentication, per-agent tool policy (also filters `tools/list`), rate limiting. *(done)*
3. **Reliability:** replicas, circuit breakers, safe failover, idempotency keys, and rate limits shared through Redis. *(done)*
4. **Integrity and visibility:** tool-definition pinning (hash drift blocks the tool), audit log, OpenTelemetry traces.
5. **Benchmarks:** p50/p99 latency overhead, throughput and failover time, plus an experiment that runs agents through Tollgate while a fault injector breaks the tool servers.

Benchmark numbers will be published here only after they have been measured.

## Stack

Python 3.11, FastAPI, httpx (async), pydantic, PyYAML, PyJWT, Redis (rate limits, idempotency keys), Docker Compose, pytest, fakeredis. Planned: Postgres (audit log, tool pins), OpenTelemetry, Locust or k6.
