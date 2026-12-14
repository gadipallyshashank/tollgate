"""The load generator's statistics, and the gateway's ClientSet."""

import math

import httpx

from bench.loadgen import Sample, percentile, summarize
from tollgate.upstream import ClientSet


def test_percentile_is_nearest_rank():
    values = [float(v) for v in range(1, 101)]  # 1..100
    assert percentile(values, 50) == 50
    assert percentile(values, 99) == 99
    assert percentile(values, 100) == 100
    assert percentile([7.0], 99) == 7
    assert math.isnan(percentile([], 50))


def test_summarize_counts_errors_and_uses_only_ok_latencies():
    samples = [Sample(0, 10, True), Sample(0, 30, True), Sample(0, 20, True),
               Sample(0, 5000, False, "ConnectTimeout"), Sample(0, 1, False, "ConnectTimeout")]
    s = summarize(samples)
    assert (s["requests"], s["ok"]) == (5, 3)
    assert s["errors"] == {"ConnectTimeout": 2}
    assert (s["p50_ms"], s["max_ms"], s["mean_ms"]) == (20, 30, 20)


async def test_client_set_takes_turns_and_closes_all():
    used: list[int] = []

    def client(n: int) -> httpx.AsyncClient:
        def handler(request: httpx.Request) -> httpx.Response:
            used.append(n)
            return httpx.Response(200, json={})
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    clients = ClientSet([client(0), client(1), client(2)])
    for _ in range(6):
        await clients.post("http://upstream/mcp", json={})
    assert used == [0, 1, 2, 0, 1, 2]
    await clients.aclose()
    assert all(c.is_closed for c in clients.clients)
