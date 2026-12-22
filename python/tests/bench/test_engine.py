# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import dataclasses

from shardnet.bench.engine import Engine, run_workload
from shardnet.bench.series import SlotSummary
from shardnet.bench.stats import Recorder
from shardnet.bench.workload import Workload

from . import servers

FAST = Workload(conns=2, depth=4, size=32, duration=0.2, warmup=0.05)


def workload(port: int, **changes: object) -> Workload:
    return dataclasses.replace(FAST, port=port, **changes)  # type: ignore[arg-type]


async def test_closed_loop_keeps_depth_requests_in_flight() -> None:
    async with servers.Server(servers.echo) as srv:
        engine = Engine(workload(srv.port))
        snap = await engine.run()
    assert snap.requests > 50
    assert snap.bytes == snap.requests * 32
    assert snap.error_total == 0
    assert snap.codes == {"ok": snap.requests}
    assert 0.19 < snap.elapsed_s < 0.4
    assert srv.accepted == 2
    assert snap.connects == 2
    assert snap.hist.total == snap.requests


async def test_connections_are_closed_after_the_run() -> None:
    async with servers.Server(servers.echo) as srv:
        engine = Engine(workload(srv.port))
        await engine.run()
        assert engine.connections == []
        assert engine.done


async def test_refused_connections_count_connect_errors() -> None:
    async with servers.Server(servers.echo) as srv:
        port = srv.port
    snap = await Engine(workload(port, warmup=0)).run()
    assert snap.requests == 0
    assert snap.errors["connect"] >= 2
    assert "refused" in snap.last_error.lower()


async def test_reconnects_after_the_server_closes() -> None:
    async with servers.Server(servers.echo_then_close(32 * 10)) as srv:
        snap = await Engine(workload(srv.port, depth=1)).run()
    assert srv.accepted > 2
    assert 2 < snap.connects <= srv.accepted  # the last may land after the end
    assert snap.requests > 10


async def test_http_status_codes_are_counted() -> None:
    async with servers.Server(servers.http_responder(404, b"missing")) as srv:
        snap = await Engine(workload(srv.port, proto="http", depth=2)).run()
    assert snap.requests > 0
    assert snap.codes == {"404": snap.requests}
    assert snap.error_total == 0


async def test_resp_mix_against_a_fake_store() -> None:
    async with servers.Server(servers.resp_store) as srv:
        w = workload(srv.port, proto="resp", resp_ops="get=1,set=1", keyspace=4)
        snap = await Engine(w).run()
    assert snap.error_total == 0
    assert set(snap.codes) <= {"ok", "bulk", "nil"}
    assert snap.codes["ok"] > 0
    assert snap.codes["bulk"] > 0


async def test_line_protocol() -> None:
    handler = servers.line_server(lambda line: b"PONG" if line == b"PING" else b"ERR")
    async with servers.Server(handler) as srv:
        snap = await Engine(workload(srv.port, proto="line", line="PING")).run()
    assert snap.requests > 0
    assert snap.codes == {"ok": snap.requests}


def test_run_workload_uses_a_fresh_loop() -> None:
    snap = run_workload(workload(1, warmup=0, duration=0.05, connect_timeout=0.2))
    assert snap.requests == 0
    assert snap.errors["connect"] >= 1


async def test_silent_server_causes_timeouts_and_reconnects() -> None:
    async with servers.Server(servers.silent) as srv:
        w = workload(srv.port, conns=1, warmup=0, duration=0.3, timeout=0.04)
        snap = await Engine(w).run()
    assert snap.requests == 0
    assert snap.errors["timeout"] >= 2
    assert srv.accepted >= 2


async def test_slow_server_slower_than_the_timeout() -> None:
    async with servers.Server(servers.delayed_echo(0.2)) as srv:
        w = workload(srv.port, conns=1, depth=1, warmup=0, duration=0.15, timeout=0.03)
        snap = await Engine(w).run()
    assert snap.errors["timeout"] >= 1
    assert snap.requests == 0


async def test_slow_server_within_the_timeout_shows_in_latency() -> None:
    async with servers.Server(servers.delayed_echo(0.02)) as srv:
        w = workload(srv.port, conns=1, depth=1, warmup=0, duration=0.15)
        snap = await Engine(w).run()
    assert snap.error_total == 0
    assert snap.hist.min is not None
    assert snap.hist.min >= 20_000_000


def test_sweep_interval_is_a_quarter_of_the_timeout() -> None:
    assert Engine(workload(1, timeout=0.4)).sweep_interval() == 0.1
    assert Engine(workload(1, timeout=60)).sweep_interval() == 0.25
    assert Engine(workload(1, proto="udp", udp_loss=0.2)).sweep_interval() == 0.05


async def test_ramp_spreads_connection_opens() -> None:
    async with servers.Server(servers.echo) as srv:
        w = workload(srv.port, conns=4, warmup=0.3, duration=0.05, ramp=0.24)
        engine = Engine(w)
        snap = await engine.run()
    assert srv.accepted == 4
    first, last = srv.accept_times[0], srv.accept_times[-1]
    assert last - first >= 0.17  # slot 3 waits 0.18 s
    assert snap.error_total == 0


def test_ramp_start_offsets() -> None:
    engine = Engine(workload(1, conns=4, ramp=2.0))
    assert [engine.ramp_start(i) for i in range(4)] == [
        0,
        500_000_000,
        1_000_000_000,
        1_500_000_000,
    ]


async def test_open_loop_sends_at_the_requested_rate() -> None:
    async with servers.Server(servers.echo) as srv:
        w = workload(srv.port, conns=2, depth=4, warmup=0.1, duration=0.4, rate=500)
        snap = await Engine(w).run()
    assert snap.error_total == 0
    assert 170 <= snap.requests <= 230  # 500/s for 0.4 s
    assert snap.unsent <= 2
    assert snap.hist.percentile(50) < 20_000_000


async def test_open_loop_latency_includes_time_spent_waiting() -> None:
    """One connection, depth 1, a 20 ms server and 200 req/s offered.

    The server completes at most 50 req/s, so requests queue behind each
    other and the measured latency must grow far beyond the 20 ms
    service time; a closed loop would report about 20 ms throughout.
    """
    async with servers.Server(servers.delayed_echo(0.02)) as srv:
        w = workload(srv.port, conns=1, depth=1, warmup=0, duration=0.4, rate=200)
        snap = await Engine(w).run()
    assert snap.requests >= 5
    assert snap.hist.max is not None
    assert snap.hist.max > 100_000_000
    assert snap.hist.percentile(50) > 50_000_000
    assert snap.unsent > 20  # 80 offered, at most ~20 served


async def test_open_loop_survives_refused_connections() -> None:
    async with servers.Server(servers.echo) as srv:
        port = srv.port
    snap = await Engine(workload(port, warmup=0, duration=0.1, rate=1000)).run()
    assert snap.requests == 0
    assert snap.errors["connect"] >= 1


class StopAfter(Recorder):
    """Stops its engine once ``n`` requests are recorded."""

    def __init__(self, n: int) -> None:
        super().__init__()
        self.n = n
        self.engine: Engine | None = None

    def record(self, latency_ns: int, now_ns: int, code: str = "ok") -> None:
        super().record(latency_ns, now_ns, code)
        if self.requests == self.n and self.engine is not None:
            self.engine.stop()


async def test_stop_ends_the_run_early_with_partial_results() -> None:
    rec = StopAfter(20)
    async with servers.Server(servers.echo) as srv:
        engine = Engine(workload(srv.port, warmup=0, duration=30), recorder=rec)
        rec.engine = engine
        snap = await asyncio.wait_for(engine.run(), 5)
    assert engine.interrupted
    assert snap.requests >= 20
    assert snap.elapsed_s < 5


async def test_stop_during_warmup_measures_nothing() -> None:
    async with servers.Server(servers.echo) as srv:
        engine = Engine(workload(srv.port, warmup=30, duration=30))
        engine.stop()
        snap = await asyncio.wait_for(engine.run(), 5)
    assert snap.requests == 0
    assert snap.elapsed_s == 0


async def test_progress_receives_each_completed_second() -> None:
    seen: list[SlotSummary] = []
    async with servers.Server(servers.echo) as srv:
        engine = Engine(workload(srv.port, warmup=0, duration=1.2))
        engine.progress = seen.append
        snap = await engine.run()
    assert [s.second for s in seen] == [0]
    assert seen[0].rps == snap.series[0].requests
    assert seen[0].rps > 0
