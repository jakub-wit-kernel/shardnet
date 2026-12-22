# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import re
import shutil
import subprocess

import pytest

from shardnet.bench.result import METRICS, RunResult, load_runs
from shardnet.bench.stats import ErrorKind, Recorder
from shardnet.bench.workload import Workload

S = 1_000_000_000

# snbench.c's printf, as a regular expression.
SNBENCH_RESULT = re.compile(
    r"^RESULT proto=\w+ conns=\d+ size=\d+ depth=\d+ reqs=\d+ rps=\d+ "
    r"mbps=\d+\.\d p50_us=\d+\.\d p99_us=\d+\.\d p999_us=\d+\.\d "
    r"errors=\d+ lost=\d+$"
)


def make_result(
    *, requests: int = 1000, seconds: float = 2.0, **changes: object
) -> RunResult:
    rec = Recorder(lambda: 0)
    rec.start_measuring(0)
    for i in range(requests):
        rec.record((i % 100 + 1) * 1_000, i * 1_000)
    rec.record_bytes(requests * 64, 0)
    rec.finish(int(seconds * S))
    settings: dict[str, object] = {"conns": 4, "depth": 2, "size": 64, **changes}
    w = Workload(**settings)  # type: ignore[arg-type]
    return RunResult(w, rec.snapshot(), started_at="2026-01-01T00:00:00+00:00")


def test_metrics() -> None:
    m = make_result().metrics()
    assert set(m) == set(METRICS)
    assert m["reqs"] == 1000
    assert m["rps"] == 500
    assert m["mbps"] == pytest.approx(0.032)
    assert 49 <= m["p50_us"] <= 51
    assert 98 <= m["p99_us"] <= 101
    assert m["max_us"] == 100
    assert m["mean_us"] == pytest.approx(50.5, rel=0.01)
    assert m["errors"] == m["lost"] == 0


def test_empty_run_has_zero_rates() -> None:
    rec = Recorder(lambda: 0)
    r = RunResult(Workload(), rec.snapshot())
    m = r.metrics()
    assert m["rps"] == m["mbps"] == m["max_us"] == 0
    assert not r.ok


def test_result_line_matches_snbench_format() -> None:
    line = make_result().result_line()
    assert SNBENCH_RESULT.match(line), line
    assert line.startswith(
        "RESULT proto=tcp conns=4 size=64 depth=2 reqs=1000 rps=500 "
    )
    assert line.endswith(" errors=0 lost=0")


def test_result_line_reports_udp_depth_as_one() -> None:
    assert " depth=1 " in make_result(proto="udp", depth=8).result_line()


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_bench_sh_can_parse_the_result_line() -> None:
    # The exact parsing pipeline of scripts/bench.sh.
    script = (
        'line="$1"\n'
        "eval \"$(sed 's/^RESULT //' <<<\"$line\" | tr ' ' '\\n' | sed 's/^/r_/')\"\n"
        'echo "$r_proto|$r_conns|$r_rps|$r_p99_us|$r_p999_us|$r_errors"\n'
    )
    line = make_result().result_line()
    bash = shutil.which("bash")
    assert bash is not None
    out = subprocess.run(  # noqa: S603 - fixed script, our own output
        [bash, "-c", script, "bash", line],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    proto, conns, rps, p99, p999, errors = out.split("|")
    assert (proto, conns, rps, errors) == ("tcp", "4", "500", "0")
    assert float(p99) > 0
    assert float(p999) >= float(p99)


def test_ok_follows_snbench_exit_rule() -> None:
    r = make_result()
    assert r.ok
    r.stats.errors[ErrorKind.TIMEOUT.value] = 1
    assert not r.ok


def test_json_round_trip_keeps_everything() -> None:
    r = make_result(proto="http", headers=("X-A: 1",), rate=100)
    r.name = "row-1"
    data = json.loads(json.dumps(r.to_dict()))
    assert data["metrics"]["rps"] == 500
    assert data["label"] == "row-1"
    back = RunResult.from_dict(data)
    assert back.workload == r.workload
    assert back.stats.to_dict() == r.stats.to_dict()
    assert back.started_at == r.started_at
    assert back.result_line() == r.result_line()


def test_label_defaults_to_the_workload() -> None:
    assert make_result().label == "tcp conns=4 size=64 depth=2"


@pytest.mark.parametrize(
    ("data", "match"),
    [
        ([], "object"),
        ({"version": 99}, "version"),
        ({"workload": {"conns": 0}}, "conns"),
        ({"workload": {"bogus": 1}}, "bogus"),
    ],
)
def test_from_dict_rejects_bad_documents(data: object, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        RunResult.from_dict(data)  # type: ignore[arg-type]


def test_load_runs_accepts_one_run_or_a_report() -> None:
    r = make_result().to_dict()
    assert len(load_runs(r)) == 1
    assert len(load_runs({"runs": [r, r]})) == 2
    with pytest.raises(ValueError, match="list"):
        load_runs({"runs": {}})
