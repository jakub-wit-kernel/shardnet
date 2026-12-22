# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json

import pytest

from shardnet.bench.stats import ErrorKind, Phase, Recorder, RecorderSnapshot

S = 1_000_000_000


class FakeClock:
    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def test_warmup_is_not_recorded() -> None:
    rec = Recorder(FakeClock())
    rec.record(1_000, 0)
    rec.record_bytes(64, 0)
    rec.record_error(ErrorKind.TIMEOUT, 0)
    rec.record_lost()
    assert rec.phase is Phase.WARMUP
    assert rec.requests == rec.bytes == rec.lost == 0
    assert sum(rec.errors.values()) == 0
    assert not rec.hist


def test_measurement_window() -> None:
    clock = FakeClock(10 * S)
    rec = Recorder(clock)
    rec.start_measuring()
    assert rec.measuring
    rec.record(5_000, 10 * S + 1, "200")
    rec.record(-3, 10 * S + 2)  # clock skew never yields negative latency
    rec.record_bytes(128, 11 * S)
    rec.record_error(ErrorKind.CLOSED)
    rec.record_lost(2)
    clock.now = 12 * S
    rec.finish()
    rec.record(1, 12 * S)
    assert rec.phase is Phase.DONE
    assert rec.requests == 2
    assert rec.hist.min == 0
    assert rec.codes == {"200": 1, "ok": 1}
    assert rec.bytes == 128
    assert rec.errors["closed"] == 1
    assert rec.lost == 2
    assert rec.elapsed_s == pytest.approx(2.0)
    assert [s.requests for s in rec.series] == [2, 0]
    assert rec.series[1].bytes == 128


def test_finish_without_measuring_has_no_elapsed_time() -> None:
    rec = Recorder(FakeClock(5))
    rec.finish()
    assert rec.elapsed_s == 0.0


def test_explicit_timestamps_override_the_clock() -> None:
    rec = Recorder(FakeClock(0))
    rec.start_measuring(S)
    rec.finish(3 * S)
    assert rec.elapsed_s == 2.0


def _snapshot(latency: int, requests: int, elapsed: float) -> RecorderSnapshot:
    rec = Recorder(FakeClock())
    rec.start_measuring(0)
    for i in range(requests):
        rec.record(latency, i)
    rec.record_bytes(requests * 10, 0)
    rec.record_error(ErrorKind.PROTOCOL, 0)
    rec.finish(int(elapsed * S))
    return rec.snapshot()


def test_snapshot_merge_sums_counts_and_takes_max_time() -> None:
    a = _snapshot(1_000, 10, 1.0)
    b = _snapshot(9_000, 30, 1.5)
    a.merge(b)
    assert a.requests == 40
    assert a.bytes == 400
    assert a.errors["protocol"] == 2
    assert a.error_total == 2
    assert a.codes == {"ok": 40}
    assert a.elapsed_s == 1.5
    assert a.hist.total == 40
    assert a.series[0].requests == 40


def test_snapshot_is_independent_of_the_recorder() -> None:
    rec = Recorder(FakeClock())
    rec.start_measuring(0)
    rec.record(10, 0)
    snap = rec.snapshot()
    rec.record(20, 0)
    assert snap.hist.total == 1
    assert snap.series[0].requests == 1


def test_snapshot_round_trips_through_json() -> None:
    snap = _snapshot(2_500, 7, 0.5)
    back = RecorderSnapshot.from_dict(json.loads(json.dumps(snap.to_dict())))
    assert back.to_dict() == snap.to_dict()


def test_snapshot_defaults_include_every_error_kind() -> None:
    snap = RecorderSnapshot()
    assert set(snap.errors) == {k.value for k in ErrorKind}


@pytest.mark.parametrize(
    "bad",
    [
        {"errors": ["x"]},
        {"codes": 5},
        {"hist": {"counts": {"1": 2}, "total": 1}},
        {"series": {"a": 1}},
    ],
)
def test_from_dict_rejects_malformed_input(bad: dict[str, object]) -> None:
    with pytest.raises(ValueError, match=r"\S"):
        RecorderSnapshot.from_dict(bad)


def test_merge_keeps_the_first_error_message() -> None:
    a = RecorderSnapshot()
    b = RecorderSnapshot(last_error="connect: refused")
    a.merge(b)
    assert a.last_error == "connect: refused"
    a.merge(RecorderSnapshot(last_error="other"))
    assert a.last_error == "connect: refused"
    assert RecorderSnapshot.from_dict(a.to_dict()).last_error == "connect: refused"


def test_connects_count_in_every_phase_and_merge() -> None:
    rec = Recorder(FakeClock())
    rec.record_connect()
    rec.start_measuring(0)
    rec.record_connect()
    rec.finish(1)
    rec.record_connect()
    snap = rec.snapshot()
    assert snap.connects == 3
    snap.merge(RecorderSnapshot(connects=2))
    assert RecorderSnapshot.from_dict(snap.to_dict()).connects == 5


def test_unsent_merges_and_round_trips() -> None:
    a = RecorderSnapshot(unsent=3)
    a.merge(RecorderSnapshot(unsent=4))
    assert RecorderSnapshot.from_dict(a.to_dict()).unsent == 7
