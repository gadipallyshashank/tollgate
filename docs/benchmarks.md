# Benchmarks

What the gateway costs per call, how many calls per second it handles, and how long a call is disrupted when a replica dies. Every number here comes from `python -m bench.run`, run on one laptop. Read them as "this setup on this machine", not as a production capacity figure.

## Setup

| | |
|---|---|
| Code | commit `5b0ac1a` |
| Machine | Intel i7-11370H (4 cores, 8 threads), 16 GB RAM, Windows 11, on AC power, Windows power mode "Best performance" |
| Python | 3.11.9, one uvicorn process for the gateway (no uvloop on Windows), log level `warning` (no access log) |
| Services | Redis 7, Postgres 16 and Jaeger in Docker Desktop (WSL2) |
| Processes | gateway, two `orders` mock servers and the load generator run as separate native Windows processes on the same machine |
| Tool called | `orders__lookup_order` (read-only, answers from memory) |
| Repeats | every scenario run 3 times; tables show the median run and the range across runs |

The load generator (`bench/loadgen.py`) is small and written for this:

- **Closed loop** (latency, throughput): N workers, each sending its next request when the last one returns. Each worker has its own connection.
- **Open loop** (failover): requests are scheduled at a fixed rate whether or not earlier ones have returned, and latency is measured from the scheduled time. A closed-loop client stops sending while the server is stuck, which hides most of a stall ("coordinated omission").
- Percentiles are nearest-rank. Only successful calls count toward latency; failures are counted separately.

Raw results (every run, every failover request) are written to `bench/runs/<time>/results.json`.

## Latency per call

One request at a time (closed loop, concurrency 1), 3,000 measured calls per run after 300 warm-up calls. The gateway has already listed the tool server and pinned its tools, so this is the warm path.

| Path | p50 ms | p90 ms | p99 ms |
|---|---|---|---|
| Direct to the mock server | 2.46 | 3.68 | 5.66 |
| Through the gateway | 5.97 | 7.63 | 11.92 |
| + rate limit and idempotency key | 9.76 | 11.41 | 18.91 |
| + tracing to Jaeger | 9.61 | 12.59 | 31.93 |

What the gateway adds (median run minus direct):

| Path | at p50 | at p99 |
|---|---|---|
| Gateway: JWT check, policy, pin check (cached), audit event, forward | +3.5 ms | +6.3 ms |
| + rate limit and idempotency key (3 Redis round trips: bucket, claim, save) | +7.3 ms | +13.2 ms |
| + tracing (spans for each step, exported in batches) | +7.2 ms | +26.3 ms |

The p50 range across runs is within 0.3 ms for every path except tracing (9.52 to 10.63 ms). Each Redis round trip costs roughly 1.3 ms here, partly because Redis runs inside Docker's VM. Tracing barely moves p50 but doubles the tail, probably because the batch exporter's work lands on some requests (not measured separately).

## Throughput

N concurrent requests (closed loop), 5,000 measured calls per run. Gateway with 16 HTTP clients (the default):

| Concurrency | Direct req/s | Gateway req/s | + Redis checks req/s | Gateway p99 ms |
|---|---|---|---|---|
| 4 | 475 | 320 | 224 | 24.5 |
| 16 | 486 | 323 | 239 | 93.7 |
| 64 | 503 | 328 | 248 | 349.9 |

The gateway and the mock server are single Python processes on the same 4-core laptop as the load generator. They compete for the same CPU, so these numbers show the per-call cost under load, not what a deployed gateway could reach. The gateway is stateless: more capacity means more instances behind a load balancer.

### A bottleneck found by the benchmark: one shared HTTP client

At first the gateway sent every upstream call through one `httpx.AsyncClient`. Under load, that client's connection pool slowed down as more requests waited on it, and throughput *fell* as concurrency rose. The same thing happened with one shared client talking straight to a mock server (about 100 to 150 req/s at 64 concurrent requests, against 424 with one client per worker), so the slowdown was in the client, not the gateway's logic.

The fix (`ClientSet` in `upstream.py`) spreads calls over several clients, used in turn. `http_clients: 1` reproduces the old behaviour:

| Concurrency | 1 client req/s | 16 clients req/s | 1 client p99 ms | 16 clients p99 ms |
|---|---|---|---|---|
| 4 | 283 | 320 | 28.5 | 24.5 |
| 16 | 174 | 323 | 307.4 | 93.7 |
| 64 | 141 | 328 | 1,809.6 | 349.9 |

At 64 concurrent requests that's 2.3x the throughput and about a fifth of the p99. With the Redis checks on, 119 → 248 req/s.

## Failover

A steady 100 requests per second (open loop) to a read-only tool for 20 s, with two replicas. At 5 s the primary replica's process is killed (a hard kill, like a crash). A request counts as **slow** if it took over 100 ms or failed. **Recovery** is the time from the kill to the last slow request before a full second of normal traffic. **Later slow** counts slow requests after that: the circuit breaker sends one trial request to the dead replica every `reset_timeout_s` (10 s) to see if it came back.

The setting under test is `connect_timeout_s`: how long the gateway waits for a TCP connection before declaring a replica unreachable. A failed connection means the request never arrived, so the call can always move to the next replica.

| connect_timeout_s | Failed | Slow | Worst latency | Recovery | Later slow |
|---|---|---|---|---|---|
| 5.0 (same as the call timeout) | 0 | 208 to 236 | 2.86 to 2.98 s | 2.05 to 3.12 s (median 2.07) | 1 (19 in one run) |
| 0.25 | 0 | 29 to 32 | 267 to 356 ms | 0.27 to 0.42 s (median 0.28) | 1 |

These are 11 runs: 5 from the final run on commit `5b0ac1a` and 6 from a failover-only run of the same code just before it. A twelfth run is excluded (see below).

- No request failed in any valid run: every call to the dead primary moved to the healthy replica.
- With a 0.25 s connect timeout, about 7 times fewer requests were slowed, and recovery was about 7 times faster.
- On Windows, connecting to a port whose process has died fails after about 2 s (Windows retries the connection), not instantly as on Linux. That's why the 5.0 s setting recovers in about 2 s rather than 5. On Linux a dead local port is refused at once, so the difference would be smaller there; a remote host that has disappeared would instead use up the whole connect timeout.
- The circuit breaker (5 failures in a row) then stops new requests from trying the dead replica. Only requests sent before it opens, that is within about one connect failure of the kill, pay the wait.

### Too short a connect timeout has its own risk

In one run the laptop's charger was unplugged (Windows logs a power-source change at the same time). On battery the CPU slowed down, connecting to the *healthy* replica took longer than 0.25 s, its breaker opened too, and 256 requests failed with "upstream unavailable" for the last 3 s of the run. That run is excluded from the table above, but it shows the trade-off: a connect timeout that's too short can turn a slow but healthy server into an outage. The default is 1 s.

## What these numbers are not

- **Not production capacity.** One laptop, everything on one machine, Python on Windows without uvloop, Redis and Postgres inside Docker's VM.
- **Not a slow tool.** The mock answers in microseconds, so these numbers show the gateway's own cost. With a real tool taking 100 ms or more, the 3.5 to 7 ms the gateway adds is a small share.
- **Not cold calls.** The first call to a tool server includes the gateway listing that server and checking its tools against the pins (131 ms in one manual run).

## Mistakes the benchmark caught, in its own setup

Worth knowing before trusting any numbers, including these:

- **The laptop slept mid-run.** The first full run went on for 9 hours. `bench/run.py` now keeps Windows awake while it runs, and each run is checked against the Windows event log for sleep and power-source changes.
- **CPU throttling.** A later run was about 2x slower on everything, including direct calls, because the laptop was hot; the CPU was running below its base clock. The runs above were done after a cool-down, and a quick direct-call check comes before each run.
- **The load generator measured itself.** Like the gateway, it first used one shared HTTP client, and it collapsed when a failover stall left hundreds of requests in flight: it reported 21 s worst cases that were really its own queue. It also sometimes sent a request a few ms *before* its scheduled time (a Windows sleep can wake early), giving negative latencies. Both are fixed.
- **Validity check.** A failover run is rejected if its p99 before the kill is already over the 100 ms "slow" threshold, meaning the machine couldn't keep up with the request rate.

## Running them

```bash
docker compose up -d redis postgres jaeger
python -m bench.run            # about 40 minutes
python -m bench.run --quick    # a few minutes, one run each, to check the setup
python -m bench.run --only failover
```

The runner starts the mock servers and the gateway itself, with their own config, a fresh Redis database (db 2) and a `tollgate_bench` Postgres database. It writes `bench/runs/<time>/results.json`, `summary.md` and each process's log.
