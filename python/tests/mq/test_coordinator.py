# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from shardnet.mq.config import GroupConfig
from shardnet.mq.coordinator import (
    Group,
    GroupCoordinator,
    GroupState,
    JoinResult,
)
from shardnet.mq.errors import ErrorCode
from shardnet.mq.offsets import OffsetStore

from .helpers import FakeClock, wait_for

SESSION = 10_000
REBALANCE = 30_000


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
async def coord(tmp_path: Path, clock: FakeClock) -> AsyncIterator[GroupCoordinator]:
    store = OffsetStore(tmp_path / "offsets")
    store.open()
    c = GroupCoordinator(
        store,
        GroupConfig(min_session_timeout=1.0),
        partition_exists=lambda topic, p: topic == "t" and 0 <= p < 4,
        clock=clock,
    )
    yield c
    await c.shutdown()
    store.close()


def join(
    coord: GroupCoordinator,
    member_id: str = "",
    protocols: list[tuple[str, bytes]] | None = None,
    group: str = "g",
    **kwargs: object,
) -> asyncio.Task[JoinResult]:
    args: dict[str, object] = {
        "client_id": "c",
        "client_host": "127.0.0.1",
        "protocol_type": "consumer",
        "protocols": protocols or [("range", b"sub")],
        "session_timeout_ms": SESSION,
        "rebalance_timeout_ms": REBALANCE,
    }
    args.update(kwargs)
    return asyncio.create_task(coord.join(group, member_id, **args))  # type: ignore[arg-type]


async def settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def stable_member(coord: GroupCoordinator) -> JoinResult:
    result = await join(coord)
    assert result.error is ErrorCode.NONE
    sync = await coord.sync("g", result.generation, result.member_id, {})
    assert sync.error is ErrorCode.NONE
    return result


async def test_first_member_becomes_leader(coord: GroupCoordinator) -> None:
    result = await join(coord)
    assert result.error is ErrorCode.NONE
    assert result.generation == 1
    assert result.leader_id == result.member_id
    assert result.protocol == "range"
    assert result.members == ((result.member_id, b"sub"),)
    group = coord.describe("g")
    assert group is not None
    assert group.state is GroupState.COMPLETING_REBALANCE
    sync = await coord.sync("g", 1, result.member_id, {result.member_id: b"plan"})
    assert sync.assignment == b"plan"
    assert group.state is GroupState.STABLE
    assert coord.heartbeat("g", 1, result.member_id) is ErrorCode.NONE


async def test_second_member_triggers_rebalance(coord: GroupCoordinator) -> None:
    first = await stable_member(coord)
    pending = join(coord)
    await settle()
    assert not pending.done()
    group = coord.describe("g")
    assert group is not None
    assert group.state is GroupState.PREPARING_REBALANCE
    assert coord.heartbeat("g", 1, first.member_id) is ErrorCode.REBALANCE_IN_PROGRESS
    rejoined = await join(coord, first.member_id)
    second = await pending
    assert rejoined.generation == second.generation == 2
    assert rejoined.leader_id == first.member_id == second.leader_id
    assert {m for m, _ in rejoined.members} == {first.member_id, second.member_id}
    assert second.members == ()

    follower = asyncio.create_task(coord.sync("g", 2, second.member_id, {}))
    await settle()
    assert not follower.done()
    plan = {first.member_id: b"p0", second.member_id: b"p1"}
    leader_sync = await coord.sync("g", 2, first.member_id, plan)
    assert leader_sync.assignment == b"p0"
    assert (await follower).assignment == b"p1"
    assert group.state is GroupState.STABLE
    late = await coord.sync("g", 2, second.member_id, {})
    assert late.assignment == b"p1"


async def test_three_members_join_then_one_leaves(coord: GroupCoordinator) -> None:
    a = await stable_member(coord)
    b_task, c_task = join(coord), join(coord)
    await settle()
    a2 = await join(coord, a.member_id)
    b, c = await b_task, await c_task
    assert a2.generation == b.generation == c.generation == 2
    assert len(a2.members) == 3
    follower_b = asyncio.create_task(coord.sync("g", 2, b.member_id, {}))
    follower_c = asyncio.create_task(coord.sync("g", 2, c.member_id, {}))
    await coord.sync("g", 2, a.member_id, {b.member_id: b"B", c.member_id: b"C"})
    assert (await follower_b).assignment == b"B"
    assert (await follower_c).assignment == b"C"

    assert coord.leave("g", b.member_id) is ErrorCode.NONE
    assert coord.heartbeat("g", 2, a.member_id) is ErrorCode.REBALANCE_IN_PROGRESS
    a3_task = join(coord, a.member_id)
    c3 = await join(coord, c.member_id)
    a3 = await a3_task
    assert a3.generation == c3.generation == 3
    assert {m for m, _ in a3.members} == {a.member_id, c.member_id}
    assert coord.heartbeat("g", 3, b.member_id) is ErrorCode.UNKNOWN_MEMBER_ID
    assert coord.leave("g", b.member_id) is ErrorCode.UNKNOWN_MEMBER_ID


async def test_leader_leaving_hands_leadership_over(coord: GroupCoordinator) -> None:
    a = await stable_member(coord)
    b_task = join(coord)
    await settle()
    await join(coord, a.member_id)
    b = await b_task
    coord.leave("g", a.member_id)
    b2 = await join(coord, b.member_id)
    assert b2.leader_id == b.member_id
    assert b2.generation == 3


async def test_session_timeout_expires_silent_member(
    coord: GroupCoordinator, clock: FakeClock
) -> None:
    a = await stable_member(coord)
    b_task = join(coord)
    await settle()
    await join(coord, a.member_id)
    b = await b_task
    await coord.sync("g", 2, a.member_id, {})
    clock.now += SESSION // 2
    assert coord.heartbeat("g", 2, a.member_id) is ErrorCode.NONE
    clock.now += SESSION // 2 + 1
    coord.tick()
    group = coord.describe("g")
    assert group is not None
    assert set(group.members) == {a.member_id}
    assert group.state is GroupState.PREPARING_REBALANCE
    assert coord.heartbeat("g", 2, b.member_id) is ErrorCode.UNKNOWN_MEMBER_ID
    a3 = await join(coord, a.member_id)
    assert a3.generation == 3


async def test_waiting_members_do_not_expire(
    coord: GroupCoordinator, clock: FakeClock
) -> None:
    a = await stable_member(coord)
    b_task = join(coord)
    await settle()
    clock.now += SESSION * 2
    coord.tick()
    group = coord.describe("g")
    assert group is not None
    # a never rejoined and its session lapsed; b is blocked in JoinGroup.
    assert a.member_id not in group.members
    b = await b_task
    assert b.generation == 2
    assert b.leader_id == b.member_id


async def test_rebalance_timeout_drops_members_that_do_not_rejoin(
    coord: GroupCoordinator, clock: FakeClock
) -> None:
    a = await stable_member(coord)
    b_task = join(coord)
    await settle()
    for _ in range(REBALANCE // 5000):
        clock.now += 5000
        assert coord.heartbeat("g", 1, a.member_id) is ErrorCode.REBALANCE_IN_PROGRESS
        coord.tick()
        await settle()
    assert b_task.done()
    b = b_task.result()
    assert b.generation == 2
    assert coord.heartbeat("g", 1, a.member_id) is ErrorCode.UNKNOWN_MEMBER_ID


async def test_new_join_during_sync_restarts_the_rebalance(
    coord: GroupCoordinator,
) -> None:
    a = await stable_member(coord)
    b_task = join(coord)
    await settle()
    await join(coord, a.member_id)
    b = await b_task
    follower = asyncio.create_task(coord.sync("g", 2, b.member_id, {}))
    await settle()
    c_task = join(coord)
    await settle()
    assert (await follower).error is ErrorCode.REBALANCE_IN_PROGRESS
    stale = await coord.sync("g", 2, a.member_id, {})
    assert stale.error is ErrorCode.REBALANCE_IN_PROGRESS
    a3_task = join(coord, a.member_id)
    b3 = await join(coord, b.member_id)
    assert (await a3_task).generation == b3.generation == (await c_task).generation == 3


async def test_stale_generation_is_fenced(coord: GroupCoordinator) -> None:
    a = await stable_member(coord)
    b_task = join(coord)
    await settle()
    await join(coord, a.member_id)
    b = await b_task
    await coord.sync("g", 2, a.member_id, {})
    old = await coord.commit_offsets("g", 1, a.member_id, [("t", 0, 5, None)])
    assert old == {("t", 0): ErrorCode.ILLEGAL_GENERATION}
    assert coord.heartbeat("g", 1, a.member_id) is ErrorCode.ILLEGAL_GENERATION
    assert (await coord.sync("g", 1, b.member_id, {})).error is (
        ErrorCode.ILLEGAL_GENERATION
    )
    ok = await coord.commit_offsets("g", 2, b.member_id, [("t", 1, 7, "m")])
    assert ok == {("t", 1): ErrorCode.NONE}
    fetched = coord.fetch_offsets("g", [("t", 0), ("t", 1)])
    assert fetched[("t", 0)] is None
    assert fetched[("t", 1)] is not None
    assert fetched[("t", 1)].offset == 7  # type: ignore[union-attr]


async def test_commit_validation(coord: GroupCoordinator) -> None:
    a = await join(coord)
    during_sync = await coord.commit_offsets("g", 1, a.member_id, [("t", 0, 1, None)])
    assert during_sync[("t", 0)] is ErrorCode.REBALANCE_IN_PROGRESS
    await coord.sync("g", 1, a.member_id, {})
    mixed = await coord.commit_offsets(
        "g", 1, a.member_id, [("t", 0, 1, None), ("t", 9, 1, None), ("t", 1, -5, None)]
    )
    assert mixed == {
        ("t", 0): ErrorCode.NONE,
        ("t", 9): ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
        ("t", 1): ErrorCode.INVALID_REQUEST,
    }
    unknown = await coord.commit_offsets("g", 1, "ghost", [("t", 0, 1, None)])
    assert unknown[("t", 0)] is ErrorCode.UNKNOWN_MEMBER_ID
    standalone = await coord.commit_offsets("g", -1, "", [("t", 0, 1, None)])
    assert standalone[("t", 0)] is ErrorCode.UNKNOWN_MEMBER_ID
    no_group = await coord.commit_offsets("", -1, "", [("t", 0, 1, None)])
    assert no_group[("t", 0)] is ErrorCode.INVALID_GROUP_ID


async def test_standalone_commit_for_group_without_members(
    coord: GroupCoordinator,
) -> None:
    result = await coord.commit_offsets("solo", -1, "", [("t", 2, 40, None)])
    assert result == {("t", 2): ErrorCode.NONE}
    assert coord.fetch_offsets("solo", None)[("t", 2)].offset == 40  # type: ignore[union-attr]
    group = coord.describe("solo")
    assert group is not None
    assert group.state is GroupState.EMPTY
    coord.tick()
    assert coord.describe("solo") is not None


async def test_empty_group_without_offsets_is_removed(coord: GroupCoordinator) -> None:
    a = await stable_member(coord)
    coord.leave("g", a.member_id)
    group = coord.describe("g")
    assert group is not None
    assert group.state is GroupState.EMPTY
    coord.tick()
    assert coord.describe("g") is None
    assert group.state is GroupState.DEAD


async def test_offsets_survive_a_coordinator_restart(
    tmp_path: Path, coord: GroupCoordinator
) -> None:
    a = await stable_member(coord)
    await coord.commit_offsets("g", 1, a.member_id, [("t", 3, 99, "meta")])
    coord.store.close()
    store = OffsetStore(tmp_path / "offsets")
    store.open()
    fresh = GroupCoordinator(store, GroupConfig(), partition_exists=lambda t, p: True)
    committed = fresh.fetch_offsets("g", [("t", 3)])[("t", 3)]
    assert committed is not None
    assert (committed.offset, committed.metadata) == (99, "meta")
    coord.store.open()
    store.close()


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"session_timeout_ms": 10}, ErrorCode.INVALID_SESSION_TIMEOUT),
        ({"session_timeout_ms": 10**9}, ErrorCode.INVALID_SESSION_TIMEOUT),
        ({"group": ""}, ErrorCode.INVALID_GROUP_ID),
        ({"member_id": "ghost"}, ErrorCode.UNKNOWN_MEMBER_ID),
        ({"protocols": []}, ErrorCode.INCONSISTENT_GROUP_PROTOCOL),
        ({"protocol_type": ""}, ErrorCode.INCONSISTENT_GROUP_PROTOCOL),
    ],
)
async def test_join_validation(
    coord: GroupCoordinator, kwargs: dict[str, object], code: ErrorCode
) -> None:
    protocols = kwargs.pop("protocols", None)
    result = await join(
        coord,
        protocols=protocols if protocols is not None else [("range", b"")],  # type: ignore[arg-type]
        **kwargs,
    )
    if protocols == []:
        result = await coord.join(
            "g",
            "",
            client_id="c",
            client_host="h",
            protocol_type="consumer",
            protocols=[],
            session_timeout_ms=SESSION,
            rebalance_timeout_ms=REBALANCE,
        )
    assert result.error is code


async def test_inconsistent_protocols_are_refused(coord: GroupCoordinator) -> None:
    await stable_member(coord)
    other_type = await join(coord, protocol_type="connect")
    assert other_type.error is ErrorCode.INCONSISTENT_GROUP_PROTOCOL
    disjoint = await join(coord, protocols=[("sticky", b"")])
    assert disjoint.error is ErrorCode.INCONSISTENT_GROUP_PROTOCOL


async def test_protocol_follows_leader_preference(coord: GroupCoordinator) -> None:
    leader = await join(coord, protocols=[("roundrobin", b"L"), ("range", b"l")])
    await coord.sync("g", 1, leader.member_id, {})
    other_task = join(coord, protocols=[("range", b"o"), ("roundrobin", b"O")])
    await settle()
    again = await join(
        coord, leader.member_id, protocols=[("roundrobin", b"L"), ("range", b"l")]
    )
    await other_task
    assert again.protocol == "roundrobin"
    assert dict(again.members)[leader.member_id] == b"L"
    assert b"O" in dict(again.members).values()


async def test_group_size_limit(tmp_path: Path, clock: FakeClock) -> None:
    store = OffsetStore(tmp_path / "o")
    store.open()
    coord = GroupCoordinator(
        store, GroupConfig(max_size=1), partition_exists=lambda t, p: True, clock=clock
    )
    await join(coord)
    assert (await join(coord)).error is ErrorCode.GROUP_MAX_SIZE_REACHED
    await coord.shutdown()
    store.close()


async def test_initial_rebalance_delay_gathers_members(
    tmp_path: Path, clock: FakeClock
) -> None:
    store = OffsetStore(tmp_path / "o")
    store.open()
    coord = GroupCoordinator(
        store,
        GroupConfig(initial_rebalance_delay=3.0),
        partition_exists=lambda t, p: True,
        clock=clock,
    )
    a_task, b_task = join(coord), join(coord)
    await settle()
    coord.tick()
    await settle()
    assert not a_task.done()
    clock.now += 3000
    coord.tick()
    a, b = await a_task, await b_task
    assert a.generation == b.generation == 1
    await coord.shutdown()
    store.close()


async def test_shutdown_releases_waiters(coord: GroupCoordinator) -> None:
    a = await stable_member(coord)
    pending = join(coord)
    await settle()
    await coord.shutdown()
    assert (await pending).error is ErrorCode.BROKER_SHUTTING_DOWN
    assert (await join(coord)).error is ErrorCode.BROKER_SHUTTING_DOWN
    assert coord.heartbeat("g", 1, a.member_id) is ErrorCode.UNKNOWN_MEMBER_ID


async def test_ticker_runs_in_background(tmp_path: Path) -> None:
    store = OffsetStore(tmp_path / "o")
    store.open()
    coord = GroupCoordinator(
        store,
        GroupConfig(min_session_timeout=0.05, check_interval=0.01),
        partition_exists=lambda t, p: True,
    )
    coord.start()
    result = await join(coord, session_timeout_ms=50)
    await coord.sync("g", 1, result.member_id, {})
    await wait_for(lambda: coord.describe("g") is None)
    await coord.shutdown()
    store.close()


def test_illegal_transition_is_a_bug() -> None:
    group = Group("g")
    with pytest.raises(RuntimeError, match="Empty -> Stable"):
        group.transition(GroupState.STABLE)


async def test_delete_group(coord: GroupCoordinator) -> None:
    a = await stable_member(coord)
    await coord.commit_offsets("g", 1, a.member_id, [("t", 0, 5, None)])
    assert await coord.delete_group("g") is ErrorCode.GROUP_NOT_EMPTY
    coord.leave("g", a.member_id)
    assert await coord.delete_group("g") is ErrorCode.NONE
    assert coord.describe("g") is None
    assert coord.fetch_offsets("g", None) == {}
    assert await coord.delete_group("g") is ErrorCode.GROUP_ID_NOT_FOUND
    await coord.commit_offsets("solo", -1, "", [("t", 1, 3, None)])
    coord.groups.clear()  # offsets only, as after a restart
    assert await coord.delete_group("solo") is ErrorCode.NONE
