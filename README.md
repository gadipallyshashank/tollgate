# Tollgate

A reliability- and security-focused gateway for [Model Context Protocol](https://modelcontextprotocol.io) (MCP) tool servers.

AI agents call tools (refund an order, query a database, send an email) through MCP servers. Tollgate sits between agents and those servers: agents connect to one endpoint, and Tollgate routes each call to the right server. The goal is to stop the failures that hurt most once tools have side effects: an outage when one server goes down, a refund that runs twice because the agent retried, a tool whose description was quietly changed to inject instructions.

New to the idea? [How Tollgate works](docs/how-tollgate-works.md) walks through one request and a double-refund example. [MCP gateway comparison](docs/mcp-gateway-comparison.md) covers the existing gateways and the gaps Tollgate targets.

> **Status: Milestones 1–5 done**, including measured [benchmarks](docs/benchmarks.md). See [Roadmap](#roadmap).

## What works today

- **One endpoint, many servers.** `POST /mcp` accepts MCP JSON-RPC requests. `tools/list` merges the tools of every configured server; `tools/call` routes to the right one.
- **Namespaced tools.** Tools appear as `<upstream>__<tool>`, for example `payments__refund_order`, so two servers can both have a tool called `search`.
- **Failure isolation.** If one server is down, `tools/list` still returns the other servers' tools and names the missing server in `_meta["tollgate/unavailableUpstreams"]`. A call to a down server returns JSON-RPC error `-32001` (upstream unavailable) instead of hanging.
- **Stateless MCP.** Targets MCP revision 2026-07-28, which has no sessions, so any number of gateway instances can run behind a plain load balancer. `initialize` is still answered for clients on older revisions.
- **Streamable HTTP upstreams.** Reads both plain JSON and Server-Sent Events responses from upstream servers.
- **Authentication.** Every `/mcp` request needs a JWT (`Authorization: Bearer ...`), signed with HS256 and checked for signature, expiry, issuer and audience. The token's `sub` claim is the agent id. Missing or invalid tokens get HTTP 401 before the request body is even read.
- **Per-agent tool policy.** Each agent has an allow list of tool name patterns (`orders__*`). `tools/list` only shows an agent the tools it may use, and a call to any other tool gets the same "Unknown tool" error as a tool that doesn't exist, so agents can't probe for hidden tools. Agents not in the config can use nothing.
- **Rate limiting.** An optional token bucket per agent (`per_minute`, `burst`) on `tools/call`. Over the limit, the gateway returns HTTP 429 with a `Retry-After` header, and the call never reaches the tool server. Buckets live in Redis and are updated by one Lua script, so the limit holds across every gateway instance and two instances can't both take the last token.
- **Tool-definition pinning.** Each tool's definition (description, schemas and annotations) is hashed and pinned in Postgres the first time Tollgate sees it. If a server later changes a tool, the gateway hides the tool from `tools/list`, refuses calls to it (-32008), and logs an alert, until an admin reviews and approves the change. This stops tool poisoning and "rug pulls". Annotations are pinned too: otherwise a server could flip `readOnlyHint` on a refund tool and make the gateway fail over (re-run) timed-out refunds. A call is only forwarded for a tool the gateway has listed and checked; on its first call to a server, the gateway lists that server first.
- **Audit log.** Every `/mcp` request becomes one row in Postgres: time, request ID, agent, tool, arguments, idempotency key, outcome, error code, upstream, the replica that served it, and latency. Outcomes record the real reason, e.g. `denied` for a policy refusal even though the agent was told "Unknown tool", and `replayed` for an idempotent retry. Each response carries the request ID in an `X-Request-Id` header. Rows are queued in memory and written in batches by a background task, so the database is never on a tool call's path. If Postgres is down, audit rows are dropped and counted, and tool calls keep working.
- **Tracing.** With an OTLP endpoint configured, every request is traced with OpenTelemetry. The trace shows the gateway's steps (rate limit, pin check, idempotency claim), each replica attempt (with breaker state, and whether the tool may have run), skipped replicas, and the Redis commands and HTTP calls underneath. An agent's `traceparent` is continued, and Tollgate forwards it to the tool server, so one trace covers agent → gateway → tool. The request ID, agent, tool and outcome are on the request's span, matching its audit row. Off by default.
- **Idempotency keys.** Send `Idempotency-Key: <key>` with a `tools/call`, and a retry with the same key gets the saved response instead of running the tool again, even through a different gateway instance. The key is claimed with Redis `SET NX`, so two requests racing with one key can't both run it. If the call may have run but the outcome is unknown (a timeout), that error is saved too, so a retry can't run it a second time. If the call certainly never arrived, the key is released and a retry can run it. Reusing a key for different arguments is refused. Keys are scoped per agent and kept for 24 hours.
- **Replicas and circuit breakers.** Each upstream can list several replica URLs, tried in order. Each replica has its own circuit breaker: after a number of failures in a row it opens, and calls skip that replica until a trial call after the reset timeout succeeds. Each replica also has its own connection pool, so calls stuck connecting to a dead replica can't use up the connections the healthy one needs, and a separate, shorter connect timeout (`connect_timeout_s`) detects a dead replica sooner than the call timeout would.
- **Failover that won't run a side effect twice.** If the connection is refused, the request never arrived, so the call moves to the next replica. After a timeout or a 5xx the tool may already have run, so only read-only or idempotent tools move on. Calls to other tools return "outcome unknown" (-32004) instead of risking a double refund. Tollgate reads `readOnlyHint` and `idempotentHint` from each server's tool definitions, and the config can override them. See [When failover is safe](docs/how-tollgate-works.md#when-failover-is-safe).
- **Mock servers.** `orders` and `payments` mock MCP servers with deterministic state. The payments mock records every refund it executes, so duplicate side effects can be counted exactly. `POST /_faults` switches a mock between `ok`, `fail` (HTTP 503) and `slow` (does the work, then answers late), for testing failover.

## Performance

Measured on one laptop (i7-11370H, Windows 11, everything on the same machine); full method and caveats in [docs/benchmarks.md](docs/benchmarks.md).

- **Overhead per call:** +3.5 ms at p50 and +6.3 ms at p99 over calling the tool server directly; +7.3 ms / +13.2 ms with a rate limit and an idempotency key (3 Redis round trips).
- **Throughput:** 328 req/s at 64 concurrent requests from one gateway process. Spreading upstream calls over 16 HTTP clients instead of one shared client raised this from 141 req/s and cut p99 from 1.8 s to 0.35 s.
- **Failover:** with the primary replica killed under 100 req/s of read-only calls, no request failed. A 0.25 s connect timeout brought recovery from about 2.1 s to 0.28 s and the worst request from 2.9 s to under 0.4 s.

## Quickstart

Requires Python 3.11 or later.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
cp config/gateway.example.yaml config/gateway.yaml
docker compose up -d redis postgres   # Redis: rate limits, idempotency keys; Postgres: tool pins, audit log
                                      # add jaeger to view traces (see Tracing below)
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
    connect_timeout_s: 1    # give up on a connection sooner than on a call (the default; capped by timeout_s)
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
postgres_dsn: "postgresql://tollgate:tollgate@127.0.0.1:5433/tollgate"   # the default
http_clients: 16            # per replica, upstream calls are spread over this many HTTP clients (the default)
upstream_connections: 128   # per replica, shared by those clients (the default)
```

Upstream names must be unique and must not contain the separator. The secret must be at least 32 bytes, and the gateway refuses to start without one. The gateway connects to Redis and Postgres at startup and won't start without them. If either goes down while it runs, `tools/call` fails closed (-32005): without them it can't keep rate limits, idempotency promises or pin checks. The Docker Postgres listens on port 5433, so it doesn't clash with a locally installed Postgres on 5432.

### Reviewing a changed tool

```bash
python -m tollgate.pins list                           # every pin; changed tools show as BLOCKED
python -m tollgate.pins diff payments refund_order     # approved vs changed definition
python -m tollgate.pins approve payments refund_order  # accept the change (records who approved)
```

If the server goes back to the approved definition, the tool is unblocked on the next `tools/list` without an approval.

### Querying the audit log

```sql
-- Why did the bot refund order 9281?
SELECT ts, agent, arguments, outcome, replica
FROM audit_log
WHERE tool = 'payments__refund_order' AND arguments->>'order_id' = '9281';

-- What was refused in the last hour, and why?
SELECT agent, tool, outcome, count(*) FROM audit_log
WHERE ts > now() - interval '1 hour' AND outcome NOT IN ('ok', 'tool_error', 'replayed')
GROUP BY 1, 2, 3 ORDER BY 4 DESC;
```

### Tracing

```yaml
otel:
  endpoint: "http://127.0.0.1:4318"   # OTLP/HTTP; unset (the default) turns tracing off
  service_name: tollgate
```

`docker compose up -d jaeger` starts Jaeger. Open http://127.0.0.1:16686 and pick the `tollgate` service. Any OTLP backend works (Phoenix, Grafana Tempo, Honeycomb). Spans are sent in batches every 5 seconds by default; set `OTEL_BSP_SCHEDULE_DELAY` (milliseconds) to change that. A normal shutdown (Ctrl+C) sends what's buffered, but a killed process loses its last unsent spans.

Outcomes: `ok`, `tool_error`, `replayed`, `denied`, `rate_limited`, `blocked`, `outcome_unknown`, `unavailable`, `store_unavailable`, `idempotency_conflict`, `unauthenticated`, `invalid_request`, `notification`, `error`, `internal_error`. Requests that fail authentication are recorded without reading their body, so they have no agent or tool. Arguments are stored in full; redacting sensitive fields per tool isn't built yet.

### Error codes

| Situation | HTTP | JSON-RPC code |
|---|---|---|
| Missing or invalid token | 401 | -32002 |
| Tool not allowed, or doesn't exist | 200 | -32602 (Unknown tool) |
| Over the rate limit | 429 + `Retry-After` | -32003 |
| No replica reachable (the tool didn't run; safe to retry) | 200 | -32001 |
| Failed after the request was sent (the tool may have run) | 200 | -32004 |
| Redis or Postgres unavailable (fails closed) | 200 | -32005 |
| Another request with this `Idempotency-Key` is still running | 200 | -32006 |
| `Idempotency-Key` already used for a different call | 200 | -32007 |
| Tool definition changed since it was approved | 200 | -32008 |

## Tests

```bash
pytest
```

The tests run the gateway and the mock servers in one process, joined by an in-memory HTTP transport, so they need no ports or network. They cover routing, error handling and a down upstream; authentication (expired, wrongly signed, `alg: none` and other bad tokens); tool policy; the circuit breaker, with a fake clock so those tests never sleep; failover with slow, failing and unreachable replicas; rate limiting and idempotency keys (including concurrent retries and a key shared across two gateway instances); and Redis going down. Tests also check what the tool server actually did, for example that a retried refund ran once.

Redis-backed tests use [fakeredis](https://github.com/cunla/fakeredis-py), and pinning tests use an in-memory pin store, so `pytest` needs no Docker. `tests/test_redis_integration.py` and `tests/test_postgres_integration.py` repeat the key checks against a real Redis and Postgres when they're running (`docker compose up -d redis postgres`) and skip themselves otherwise. The Postgres tests use their own `tollgate_test` database. They also cover two gateways pinning a new tool at the same moment, schema setup when several gateways start together, the admin commands, and audit rows answering a real query. Tracing tests capture spans with OpenTelemetry's in-memory exporter: the span tree of a failover, a skipped replica, and `traceparent` reaching the tool server.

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
  pins.py       tool-definition pinning, and the admin commands
  audit.py      audit events and the batching writer
  db.py         Postgres: schema, pin store, audit sink (asyncpg)
  tracing.py    OpenTelemetry setup and attribute names
  jsonrpc.py    JSON-RPC 2.0 helpers and error codes
  config.py     YAML config, validated with pydantic
mock_servers/   deterministic mock MCP servers (orders, payments)
bench/          load generator and benchmark runner (python -m bench.run)
config/         example gateway config
tests/          pytest suite
docs/           design notes
```

## Roadmap

1. **Basic proxy:** registry, JSON-RPC forwarding, mock servers, tests. *(done)*
2. **Access control:** JWT authentication, per-agent tool policy (also filters `tools/list`), rate limiting. *(done)*
3. **Reliability:** replicas, circuit breakers, safe failover, idempotency keys, and rate limits shared through Redis. *(done)*
4. **Integrity and visibility:** tool-definition pinning, audit log in Postgres, OpenTelemetry traces. *(done)*
5. **Benchmarks:** p50/p99 latency overhead, throughput and failover time. *(done, see [docs/benchmarks.md](docs/benchmarks.md))*

Next: an experiment that runs real agents through Tollgate while a fault injector breaks the tool servers, as part of a separate agent evaluation platform.

## Stack

Python 3.11, FastAPI, httpx (async), pydantic, PyYAML, PyJWT, Redis (rate limits, idempotency keys), Postgres with asyncpg (tool pins, audit log), OpenTelemetry (Jaeger locally), Docker Compose, pytest, fakeredis. Benchmarks use a small load generator of their own (`bench/loadgen.py`).
