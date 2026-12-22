# SPDX-License-Identifier: Apache-2.0
"""Group membership and offset APIs over the wire."""

from __future__ import annotations

import asyncio

import pytest

from shardnet.mq import messages as m
from shardnet.mq.broker import Broker
from shardnet.mq.coordinator import GroupState
from shardnet.mq.errors import ErrorCode

from .conftest import OpenRaw, StartBroker
from .helpers import RawConnection, wait_for


def join_req(member_id: str = "", session_ms: int = 5000) -> m.JoinGroupRequest:
    return m.JoinGroupRequest(
        "g",
        session_ms,
        member_id,
        "cli",
        "consumer",
        [m.GroupProtocol("range", b"sub")],
        10_000,
    )


async def join(
    conn: RawConnection, member_id: str = "", version: int = 1, session_ms: int = 5000
) -> m.JoinGroupResponse:
    resp = await conn.call(
        m.ApiKey.JOIN_GROUP, join_req(member_id, session_ms), version
    )
    assert isinstance(resp, m.JoinGroupResponse)
    return resp


async def sync(
    conn: RawConnection, gen: int, member: str, plan: dict[str, bytes] | None = None
) -> m.SyncGroupResponse:
    req = m.SyncGroupRequest(
        "g", gen, member, [m.SyncGroupAssignment(k, v) for k, v in (plan or {}).items()]
    )
    resp = await conn.call(m.ApiKey.SYNC_GROUP, req)
    assert isinstance(resp, m.SyncGroupResponse)
    return resp


def state(broker: Broker, group_id: str = "g") -> GroupState | None:
    group = broker.groups.describe(group_id)
    return None if group is None else group.state


def commit_req(
    gen: int, member: str, offset: int, group: str = "g"
) -> m.OffsetCommitRequest:
    return m.OffsetCommitRequest(
        group,
        gen,
        member,
        [m.OffsetCommitTopic("t", [m.OffsetCommitPartition(0, offset, "md")])],
    )


@pytest.fixture
async def ready(broker: Broker) -> Broker:
    broker.topics.create("t", 2)
    return broker


async def test_join_sync_heartbeat_leave(open_raw: OpenRaw, ready: Broker) -> None:
    conn = await open_raw(ready)
    joined = await join(conn)
    assert joined.error == 0
    assert joined.generation == 1
    assert joined.leader_id == joined.member_id
    assert [x.member_id for x in joined.members] == [joined.member_id]
    synced = await sync(conn, 1, joined.member_id, {joined.member_id: b"plan"})
    assert (synced.error, synced.assignment) == (0, b"plan")
    hb = await conn.call(
        m.ApiKey.HEARTBEAT, m.HeartbeatRequest("g", 1, joined.member_id)
    )
    assert isinstance(hb, m.HeartbeatResponse)
    assert hb.error == 0
    left = await conn.call(
        m.ApiKey.LEAVE_GROUP, m.LeaveGroupRequest("g", joined.member_id)
    )
    assert isinstance(left, m.LeaveGroupResponse)
    assert left.error == 0
    hb = await conn.call(
        m.ApiKey.HEARTBEAT, m.HeartbeatRequest("g", 1, joined.member_id)
    )
    assert isinstance(hb, m.HeartbeatResponse)
    assert hb.error == ErrorCode.UNKNOWN_MEMBER_ID


async def test_rebalance_between_two_connections(
    open_raw: OpenRaw, ready: Broker
) -> None:
    a, b = await open_raw(ready), await open_raw(ready)
    first = await join(a)
    await sync(a, 1, first.member_id)
    b_join = asyncio.create_task(join(b))
    await wait_for(lambda: state(ready) is GroupState.PREPARING_REBALANCE)
    hb = await a.call(m.ApiKey.HEARTBEAT, m.HeartbeatRequest("g", 1, first.member_id))
    assert isinstance(hb, m.HeartbeatResponse)
    assert hb.error == ErrorCode.REBALANCE_IN_PROGRESS
    a_rejoin = await join(a, first.member_id)
    second = await b_join
    assert a_rejoin.generation == second.generation == 2
    assert len(a_rejoin.members) == 2
    follower = asyncio.create_task(sync(b, 2, second.member_id))
    plan = {first.member_id: b"A", second.member_id: b"B"}
    assert (await sync(a, 2, first.member_id, plan)).assignment == b"A"
    assert (await follower).assignment == b"B"

    desc = await a.call(
        m.ApiKey.DESCRIBE_GROUPS, m.DescribeGroupsRequest(["g", "none"])
    )
    assert isinstance(desc, m.DescribeGroupsResponse)
    g, none = desc.groups
    assert (g.state, g.generation, g.protocol, g.leader_id) == (
        "Stable",
        2,
        "range",
        first.member_id,
    )
    assert {x.member_id: x.assignment for x in g.members} == plan
    assert all(x.client_host == "127.0.0.1" for x in g.members)
    assert none.error == ErrorCode.GROUP_ID_NOT_FOUND


async def test_join_v0_uses_session_timeout_for_rebalance(
    open_raw: OpenRaw, ready: Broker
) -> None:
    conn = await open_raw(ready)
    joined = await join(conn, version=0, session_ms=3000)
    group = ready.groups.describe("g")
    assert group is not None
    assert group.members[joined.member_id].rebalance_timeout_ms == 3000


async def test_commit_fencing_and_fetch(open_raw: OpenRaw, ready: Broker) -> None:
    conn = await open_raw(ready)
    joined = await join(conn)
    await sync(conn, 1, joined.member_id)
    ok = await conn.call(m.ApiKey.OFFSET_COMMIT, commit_req(1, joined.member_id, 42))
    assert isinstance(ok, m.OffsetCommitResponse)
    assert ok.topics[0].partitions[0].error == 0
    stale = await conn.call(m.ApiKey.OFFSET_COMMIT, commit_req(0, joined.member_id, 7))
    assert isinstance(stale, m.OffsetCommitResponse)
    assert stale.topics[0].partitions[0].error == ErrorCode.ILLEGAL_GENERATION

    fetched = await conn.call(
        m.ApiKey.OFFSET_FETCH,
        m.OffsetFetchRequest("g", [m.OffsetFetchTopic("t", [0, 1])]),
    )
    assert isinstance(fetched, m.OffsetFetchResponse)
    parts = fetched.topics[0].partitions
    assert [(p.partition, p.offset, p.metadata) for p in parts] == [
        (0, 42, "md"),
        (1, -1, None),
    ]
    everything = await conn.call(m.ApiKey.OFFSET_FETCH, m.OffsetFetchRequest("g", None))
    assert isinstance(everything, m.OffsetFetchResponse)
    assert [(t.name, len(t.partitions)) for t in everything.topics] == [("t", 1)]
    bad = await conn.call(m.ApiKey.OFFSET_FETCH, m.OffsetFetchRequest("", None))
    assert isinstance(bad, m.OffsetFetchResponse)
    assert bad.error == ErrorCode.INVALID_GROUP_ID


async def test_committed_offsets_survive_restart(
    open_raw: OpenRaw, start_broker: StartBroker
) -> None:
    broker = await start_broker()
    broker.topics.create("t", 1)
    conn = await open_raw(broker)
    await conn.call(m.ApiKey.OFFSET_COMMIT, commit_req(-1, "", 99, group="solo"))
    data_dir = broker.config.data_dir
    await broker.stop(drain=1)
    again = await start_broker(data_dir)
    conn = await open_raw(again)
    fetched = await conn.call(m.ApiKey.OFFSET_FETCH, m.OffsetFetchRequest("solo", None))
    assert isinstance(fetched, m.OffsetFetchResponse)
    assert fetched.topics[0].partitions[0].offset == 99
    groups = await conn.call(m.ApiKey.LIST_GROUPS, m.ListGroupsRequest())
    assert isinstance(groups, m.ListGroupsResponse)
    assert [(g.group_id, g.state) for g in groups.groups] == [("solo", "Empty")]


async def test_deleting_a_topic_drops_its_offsets(
    open_raw: OpenRaw, ready: Broker
) -> None:
    conn = await open_raw(ready)
    await conn.call(m.ApiKey.OFFSET_COMMIT, commit_req(-1, "", 5, group="solo"))
    await conn.call(m.ApiKey.DELETE_TOPICS, m.DeleteTopicsRequest(["t"]))
    fetched = await conn.call(m.ApiKey.OFFSET_FETCH, m.OffsetFetchRequest("solo", None))
    assert isinstance(fetched, m.OffsetFetchResponse)
    assert fetched.topics == []


async def test_member_expires_without_heartbeats(
    open_raw: OpenRaw, ready: Broker
) -> None:
    conn = await open_raw(ready)
    joined = await join(conn, session_ms=100)
    await sync(conn, 1, joined.member_id)
    await wait_for(lambda: ready.groups.describe("g") is None)


async def test_stop_releases_members_waiting_to_join(
    open_raw: OpenRaw, start_broker: StartBroker
) -> None:
    broker = await start_broker()
    a, b = await open_raw(broker), await open_raw(broker)
    first = await join(a)
    await sync(a, 1, first.member_id)
    pending = asyncio.create_task(join(b))
    await wait_for(lambda: state(broker) is GroupState.PREPARING_REBALANCE)
    await broker.stop(drain=2)
    assert (await pending).error == ErrorCode.BROKER_SHUTTING_DOWN
