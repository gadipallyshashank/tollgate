"""Run Tollgate's benchmarks: python -m bench.run [--quick] [--only latency,throughput,failover]

Needs Redis, Postgres and Jaeger running: docker compose up -d redis postgres jaeger

The mock servers and the gateway run as separate processes, started and
stopped here. The load generator runs in this process. Every scenario is
repeated (3 times by default), and results go to bench/runs/<time>/:
results.json (every run) and summary.md (medians across runs).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import secrets
import statistics
import subprocess
import sys
import time
from datetime import datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import yaml
from redis.asyncio import Redis

from tollgate.tokens import mint

from . import loadgen

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable
GATEWAY = "http://127.0.0.1:8100/mcp"
ORDERS_A, ORDERS_B = 9101, 9111
DIRECT = f"http://127.0.0.1:{ORDERS_A}/mcp"
REDIS_URL = "redis://127.0.0.1:6379/2"
PG_ADMIN = "postgresql://tollgate:tollgate@127.0.0.1:5433/tollgate"
PG_BENCH = "postgresql://tollgate:tollgate@127.0.0.1:5433/tollgate_bench"
JAEGER_OTLP = "http://127.0.0.1:4318"
SECRET = secrets.token_urlsafe(48)


# ── processes ───────────────────────────────────────────────────────────────

class Procs:
    """Starts processes and makes sure every one is stopped at the end."""

    def __init__(self, log_dir: Path):
        self.log_dir = log_dir
        self.running: dict[str, subprocess.Popen] = {}

    def start(self, name: str, *args: str, env: dict[str, str] | None = None) -> None:
        log = open(self.log_dir / f"{name}.log", "ab")
        self.running[name] = subprocess.Popen([PY, *args], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                              env={**os.environ, **(env or {})})

    def kill(self, name: str) -> None:
        """A hard kill (TerminateProcess on Windows): the server just disappears, like a crash."""
        proc = self.running.pop(name, None)
        if proc is not None:
            proc.kill()
            proc.wait()

    def stop_all(self) -> None:
        for name in list(self.running):
            self.kill(name)


async def wait_until_up(url: str, timeout_s: float = 30) -> None:
    deadline = time.monotonic() + timeout_s
    async with httpx.AsyncClient(timeout=1) as client:
        while time.monotonic() < deadline:
            try:
                await client.get(url)
                return
            except httpx.HTTPError:
                await asyncio.sleep(0.2)
    raise RuntimeError(f"{url} did not come up")


def start_orders(procs: Procs, name: str, port: int) -> None:
    procs.start(name, "-m", "mock_servers", "orders", "--port", str(port), "--log-level", "warning")


async def start_gateway(procs: Procs, run_dir: Path, connect_timeout_s: float = 1.0, tracing: bool = False,
                        span_delay_ms: int | None = None, http_clients: int = 16) -> None:
    config: dict[str, Any] = {
        "http_clients": http_clients,
        "redis_url": REDIS_URL,
        "postgres_dsn": PG_BENCH,
        "upstreams": [{"name": "orders", "urls": [f"http://127.0.0.1:{ORDERS_A}/mcp", f"http://127.0.0.1:{ORDERS_B}/mcp"],
                       "timeout_s": 5, "connect_timeout_s": connect_timeout_s}],
        "agents": {
            "bench": {"allow": ["*"]},
            # A limit so high it never triggers: measures the cost of checking it.
            "bench-limited": {"allow": ["*"], "rate_limit": {"per_minute": 60_000_000, "burst": 1_000_000}},
        },
    }
    if tracing:
        config["otel"] = {"endpoint": JAEGER_OTLP}
    path = run_dir / "gateway.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False))
    env = {"TOLLGATE_JWT_SECRET": SECRET}
    if span_delay_ms is not None:
        env["OTEL_BSP_SCHEDULE_DELAY"] = str(span_delay_ms)
    procs.start("gateway", "-m", "tollgate", "--config", str(path), "--port", "8100", "--log-level", "warning", env=env)
    await wait_until_up("http://127.0.0.1:8100/healthz")


async def reset_state() -> None:
    """Fresh Redis database and Postgres tables for each gateway start."""
    redis = Redis.from_url(REDIS_URL)
    await redis.flushdb()
    await redis.aclose()
    admin = await asyncpg.connect(PG_ADMIN)
    if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = 'tollgate_bench'"):
        await admin.execute("CREATE DATABASE tollgate_bench")
    await admin.close()
    bench = await asyncpg.connect(PG_BENCH)
    await bench.execute("DROP TABLE IF EXISTS tool_pins, audit_log")
    await bench.close()


# ── requests ────────────────────────────────────────────────────────────────

def token(agent: str) -> str:
    return mint(SECRET, agent, "tollgate-dev", "tollgate", ttl_s=24 * 3600)


def call_body(tool: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": {"order_id": 9281}}}


def target(kind: str, run_id: str) -> tuple[str, Any, Any]:
    """(url, body_for(i), headers_for(i)) for one way of calling lookup_order."""
    if kind == "direct":
        body = call_body("lookup_order")
        return DIRECT, lambda i: body, lambda i: {}
    body = call_body("orders__lookup_order")
    if kind == "gateway":
        headers = {"Authorization": f"Bearer {token('bench')}"}
        return GATEWAY, lambda i: body, lambda i: headers
    if kind == "gateway+redis":  # rate-limit check + idempotency key (claim + save): 3 Redis round trips
        auth = f"Bearer {token('bench-limited')}"
        return GATEWAY, lambda i: body, lambda i: {"Authorization": auth, "Idempotency-Key": f"{run_id}-{i}"}
    raise ValueError(kind)


async def warm_up_gateway() -> None:
    """List tools once, so the gateway's first-use listing and pinning aren't measured."""
    async with httpx.AsyncClient() as client:
        resp = await client.post(GATEWAY, headers={"Authorization": f"Bearer {token('bench')}"},
                                 json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert resp.json()["result"]["tools"], resp.text


# ── scenarios ───────────────────────────────────────────────────────────────

async def latency(procs: Procs, run_dir: Path, reps: int, n: int) -> dict[str, list]:
    """One request at a time: the time each call takes, without queueing."""
    out: dict[str, list] = {}
    for tracing in (False, True):
        await reset_state()
        await start_gateway(procs, run_dir, tracing=tracing)
        await warm_up_gateway()
        kinds = ["gateway+redis+tracing"] if tracing else ["direct", "gateway", "gateway+redis"]
        for rep in range(reps):
            for kind in kinds:
                url, body, headers = target(kind.replace("+tracing", ""), f"lat-{kind}-{rep}")
                samples, _ = await loadgen.closed_loop(url, body, headers, concurrency=1, requests=n, warmup=n // 10)
                out.setdefault(kind, []).append(loadgen.summarize(samples))
                print(f"  latency {kind:22} rep {rep + 1}: p50 {out[kind][-1]['p50_ms']:.2f} ms, "
                      f"p99 {out[kind][-1]['p99_ms']:.2f} ms", flush=True)
        procs.kill("gateway")
    return out


async def throughput(procs: Procs, run_dir: Path, reps: int, n: int, levels: list[int]) -> dict[str, list]:
    """Many requests at once: requests per second at each concurrency level."""
    out: dict[str, list] = {}
    # http_clients=1 is how the gateway was before ClientSet: one shared httpx client.
    for http_clients in (1, 16):
        await reset_state()
        await start_gateway(procs, run_dir, http_clients=http_clients)
        await warm_up_gateway()
        kinds = ["direct", "gateway", "gateway+redis"] if http_clients == 16 else ["gateway", "gateway+redis"]
        await throughput_runs(out, reps, n, levels, kinds, suffix=f" ({http_clients} client{'s' if http_clients > 1 else ''})")
        procs.kill("gateway")
    return out


async def throughput_runs(out: dict[str, list], reps: int, n: int, levels: list[int], kinds: list[str],
                          suffix: str) -> None:
    for rep in range(reps):
        for concurrency in levels:
            for kind in kinds:
                url, body, headers = target(kind, f"tput-{kind}-{suffix}-{concurrency}-{rep}")
                samples, wall = await loadgen.closed_loop(url, body, headers, concurrency=concurrency,
                                                          requests=n, warmup=max(n // 10, concurrency))
                summary = loadgen.summarize(samples)
                summary["rps"] = summary["ok"] / wall
                key = f"{kind}{'' if kind == 'direct' else suffix} @{concurrency}"
                out.setdefault(key, []).append(summary)
                print(f"  throughput {key:20} rep {rep + 1}: {summary['rps']:.0f} req/s, "
                      f"p99 {summary['p99_ms']:.1f} ms, errors {sum(summary['errors'].values())}", flush=True)


def failover_stats(samples: list[loadgen.Sample], start: float, kill_at_s: float) -> dict[str, Any]:
    before = sorted(s.latency_ms for s in samples if s.start - start < kill_at_s and s.ok)
    baseline_p99 = loadgen.percentile(before, 99)
    slow_ms = 100.0  # "affected": a request that took longer than this, or failed
    after = [s for s in samples if s.start - start >= kill_at_s]
    affected = sorted((s for s in after if not s.ok or s.latency_ms > slow_ms), key=lambda s: s.start)
    # The outage: slow or failed requests from the kill until a full second of
    # normal ones. Slow requests after that are the breaker's half-open trials
    # (one request every reset_timeout_s goes to the dead replica to test it).
    burst = affected[:1]
    for s in affected[1:]:
        if s.start - burst[-1].start > 1.0:
            break
        burst.append(s)
    return {
        **loadgen.summarize(after),
        "baseline_p99_ms": baseline_p99,
        # Normal traffic before the kill must not already count as slow. If it
        # does, the machine couldn't keep up with the rate and the run says
        # nothing about failover.
        "valid": baseline_p99 < slow_ms,
        "slow_threshold_ms": slow_ms,
        "affected": len(affected),
        "failed": sum(1 for s in after if not s.ok),
        # From the kill to the scheduled time of the burst's last slow request.
        "recovery_s": (burst[-1].start - start - kill_at_s) if burst else 0.0,
        "later_slow": len(affected) - len(burst),
        "samples": [[round(s.start - start, 4), round(s.latency_ms, 2), s.ok] for s in samples],
    }


async def failover(procs: Procs, run_dir: Path, reps: int, rate: float, duration_s: float,
                   kill_at_s: float) -> dict[str, list]:
    """Steady load on a read-only tool; the primary replica is killed mid-run."""
    out: dict[str, list] = {}
    for connect_timeout_s in (5.0, 0.25):  # 5.0 = same as timeout_s, i.e. no separate connect timeout
        label = f"connect_timeout_s={connect_timeout_s}"
        for rep in range(reps):
            await reset_state()
            start_orders(procs, "orders-a", ORDERS_A)
            await wait_until_up(f"http://127.0.0.1:{ORDERS_A}/_state")
            await start_gateway(procs, run_dir, connect_timeout_s=connect_timeout_s)
            await warm_up_gateway()
            url, body, headers = target("gateway", f"fo-{rep}")
            samples, start = await loadgen.open_loop(url, body, headers, rate=rate, duration_s=duration_s,
                                                     at={kill_at_s: lambda: procs.kill("orders-a")})
            stats = failover_stats(samples, start, kill_at_s)
            if not stats["valid"]:
                print(f"  WARNING: p99 before the kill was {stats['baseline_p99_ms']:.0f} ms; "
                      f"this run is not valid", flush=True)
            out.setdefault(label, []).append(stats)
            print(f"  failover {label} rep {rep + 1}: {stats['failed']} failed, {stats['affected']} slow, "
                  f"max {stats['max_ms']:.0f} ms, recovery {stats['recovery_s']:.2f} s, later slow {stats['later_slow']}", flush=True)
            procs.kill("gateway")
    return out


def keep_awake(on: bool) -> None:
    """Stop Windows from going to sleep (or turning the screen off, which on
    laptops with Modern Standby can also mean sleep) while benchmarks run.
    A first full run was ruined by the laptop sleeping mid-run.
    Closing the lid still sleeps."""
    if sys.platform == "win32":
        import ctypes
        ES_CONTINUOUS, ES_SYSTEM_REQUIRED, ES_DISPLAY_REQUIRED = 0x80000000, 0x1, 0x2
        flags = ES_CONTINUOUS | (ES_SYSTEM_REQUIRED | ES_DISPLAY_REQUIRED if on else 0)
        ctypes.windll.kernel32.SetThreadExecutionState(flags)


# ── report ──────────────────────────────────────────────────────────────────

def environment() -> dict[str, Any]:
    def run(cmd: list[str]) -> str:
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=30).stdout.strip()
        except (OSError, subprocess.TimeoutExpired):
            return "?"
    cpu = run(["powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name"]) \
        if sys.platform == "win32" else platform.processor()
    return {
        "date": datetime.now().isoformat(timespec="seconds"),
        "git_commit": run(["git", "rev-parse", "--short", "HEAD"]),
        "os": platform.platform(),
        "cpu": cpu,
        "logical_cpus": os.cpu_count(),
        "python": platform.python_version(),
        "packages": {p: version(p) for p in ("fastapi", "uvicorn", "httpx", "redis", "asyncpg", "opentelemetry-sdk")},
        "services": "Redis 7, Postgres 16 and Jaeger in Docker Desktop (WSL2); gateway, mock servers and "
                    "load generator as native Windows processes on the same machine",
        "gateway": "one process (uvicorn, no uvloop on Windows), log level warning (no access log)",
    }


def med(runs: list[dict], key: str) -> float:
    return statistics.median(r[key] for r in runs)


def spread(runs: list[dict], key: str) -> str:
    values = [r[key] for r in runs]
    return f"{min(values):.2f}–{max(values):.2f}"


def summary_md(results: dict[str, Any]) -> str:
    env = results["environment"]
    lines = [f"# Benchmark run {env['date']}", "",
             f"- Commit `{env['git_commit']}`, {env['os']}, {env['cpu']} ({env['logical_cpus']} logical CPUs), Python {env['python']}",
             f"- {env['services']}", f"- Gateway: {env['gateway']}",
             f"- Each scenario run {results['reps']} times; tables show the median run (and the range across runs).", ""]
    if "latency" in results:
        lat = results["latency"]
        lines += ["## Latency per call (one request at a time)", "",
                  "| Path | p50 ms | p90 ms | p99 ms | p50 range | p99 range |", "|---|---|---|---|---|---|"]
        for kind, runs in lat.items():
            lines.append(f"| {kind} | {med(runs, 'p50_ms'):.2f} | {med(runs, 'p90_ms'):.2f} | {med(runs, 'p99_ms'):.2f} "
                         f"| {spread(runs, 'p50_ms')} | {spread(runs, 'p99_ms')} |")
        d50, d99 = med(lat["direct"], "p50_ms"), med(lat["direct"], "p99_ms")
        lines += ["", "Added by the gateway (median run minus direct):", ""]
        for kind, runs in lat.items():
            if kind != "direct":
                lines.append(f"- {kind}: +{med(runs, 'p50_ms') - d50:.2f} ms at p50, +{med(runs, 'p99_ms') - d99:.2f} ms at p99")
        lines.append("")
    if "throughput" in results:
        tp = results["throughput"]
        lines += ["## Throughput (closed loop, N concurrent requests)", "",
                  "| Path @ N | req/s | p50 ms | p99 ms | errors | req/s range |", "|---|---|---|---|---|---|"]
        for kind, runs in tp.items():
            errors = sum(sum(r["errors"].values()) for r in runs)
            lines.append(f"| {kind} | {med(runs, 'rps'):.0f} | {med(runs, 'p50_ms'):.1f} | {med(runs, 'p99_ms'):.1f} "
                         f"| {errors} | {min(r['rps'] for r in runs):.0f}–{max(r['rps'] for r in runs):.0f} |")
        lines.append("")
    if "failover" in results:
        p = results["params"]
        lines += [f"## Failover ({p['failover_rate']:.0f} req/s to a read-only tool; primary killed at "
                  f"{p['failover_kill_at_s']:.0f} s of {p['failover_duration_s']:.0f} s)", "",
                  "| Setting | failed | slow (> 100 ms) | max ms | recovery s | recovery range | later slow (breaker trials) |",
                  "|---|---|---|---|---|---|---|"]
        warnings = []
        for label, runs in results["failover"].items():
            invalid = sum(1 for r in runs if not r["valid"])
            if invalid:
                warnings.append(f"- **{label}: {invalid} of {len(runs)} runs NOT VALID** (the machine "
                                "couldn't keep up with the rate even before the kill)")
            lines.append(f"| {label} | {sum(r['failed'] for r in runs)} total | {med(runs, 'affected'):.0f} "
                         f"| {med(runs, 'max_ms'):.0f} | {med(runs, 'recovery_s'):.2f} | {spread(runs, 'recovery_s')} "
                         f"| {med(runs, 'later_slow'):.0f} |")
        lines += [""] + warnings
        lines.append("")
    return "\n".join(lines)


async def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m bench.run")
    parser.add_argument("--quick", action="store_true", help="small runs, to check the setup")
    parser.add_argument("--only", default="latency,throughput,failover")
    args = parser.parse_args()
    only = set(args.only.split(","))
    reps = 1 if args.quick else 3
    params = {"latency_requests": 300 if args.quick else 3000,
              "throughput_requests": 1000 if args.quick else 5000, "throughput_concurrency": [4, 16, 64],
              "failover_rate": 100.0, "failover_duration_s": 8.0 if args.quick else 20.0,
              "failover_kill_at_s": 3.0 if args.quick else 5.0}

    run_dir = ROOT / "bench" / "runs" / datetime.now().strftime("%Y%m%d-%H%M%S")
    run_dir.mkdir(parents=True)
    results: dict[str, Any] = {"environment": environment(), "reps": reps, "params": params}
    procs = Procs(run_dir)
    keep_awake(True)
    try:
        start_orders(procs, "orders-a", ORDERS_A)
        start_orders(procs, "orders-b", ORDERS_B)
        await wait_until_up(f"http://127.0.0.1:{ORDERS_A}/_state")
        await wait_until_up(f"http://127.0.0.1:{ORDERS_B}/_state")
        if "latency" in only:
            print("latency", flush=True)
            results["latency"] = await latency(procs, run_dir, reps, params["latency_requests"])
        if "throughput" in only:
            print("throughput", flush=True)
            results["throughput"] = await throughput(procs, run_dir, reps, params["throughput_requests"],
                                                     params["throughput_concurrency"])
        if "failover" in only:
            print("failover", flush=True)
            procs.kill("orders-a")  # each failover run starts its own primary
            results["failover"] = await failover(procs, run_dir, reps, params["failover_rate"],
                                                 params["failover_duration_s"], params["failover_kill_at_s"])
    finally:
        procs.stop_all()
        keep_awake(False)
    (run_dir / "results.json").write_text(json.dumps(results, indent=2))
    (run_dir / "summary.md").write_text(summary_md(results), encoding="utf-8")
    print(f"\nwrote {run_dir / 'summary.md'}\n")
    print(summary_md(results))


if __name__ == "__main__":
    asyncio.run(main())
