# SPDX-License-Identifier: Apache-2.0
"""Consumer group coordinator: membership, rebalances and offset commits.

Every group moves through a small state machine::

    Empty --join--> PreparingRebalance --all joined--> CompletingRebalance
      ^                 ^      |                            |
      |                 |      +--no members left--> Empty  | leader syncs
      |                 +---- join / leave / expiry --------+
      |                 |                                   v
      +-----------------+------ join / leave / expiry ---- Stable

and to Dead when the coordinator shuts down.

A rebalance starts whenever membership changes (a member joins, leaves
or misses its session timeout). Members learn about it from their next
heartbeat (``REBALANCE_IN_PROGRESS``) and rejoin; the join completes when
every known member has rejoined or the rebalance timeout runs out, and
members that did not rejoin are dropped. Completion bumps the
*generation*, picks a protocol every member supports, and hands the
member list to the leader, which computes the assignment client-side and
returns it through SyncGroup. Followers' SyncGroup calls wait for that.

Offset commits carry the member's generation: a commit from an older
generation is fenced with ``ILLEGAL_GENERATION``, so a member that was
dropped while paused cannot overwrite progress made by its successor.

Time is read from an injectable monotonic clock and timeouts are
processed by :meth:`GroupCoordinator.tick`, which the broker calls
periodically and tests call directly.
"""

from __future__ import annotations

import asyncio
import enum
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TypeVar

from shardnet.common.log import get_logger

from .clock import Clock, monotonic_ms
from .config import GroupConfig
from .errors import ErrorCode
from .offsets import CommittedOffset, OffsetStore

__all__ = [
    "Group",
    "GroupCoordinator",
    "GroupState",
    "JoinResult",
    "Member",
    "SyncResult",
]

log = get_logger("mq.groups")

T = TypeVar("T")


class GroupState(enum.Enum):
    EMPTY = "Empty"
    PREPARING_REBALANCE = "PreparingRebalance"
    COMPLETING_REBALANCE = "CompletingRebalance"
    STABLE = "Stable"
    DEAD = "Dead"


_TRANSITIONS: dict[GroupState, frozenset[GroupState]] = {
    GroupState.EMPTY: frozenset({GroupState.PREPARING_REBALANCE, GroupState.DEAD}),
    GroupState.PREPARING_REBALANCE: frozenset(
        {GroupState.COMPLETING_REBALANCE, GroupState.EMPTY, GroupState.DEAD}
    ),
    GroupState.COMPLETING_REBALANCE: frozenset(
        {GroupState.PREPARING_REBALANCE, GroupState.STABLE, GroupState.DEAD}
    ),
    GroupState.STABLE: frozenset({GroupState.PREPARING_REBALANCE, GroupState.DEAD}),
    GroupState.DEAD: frozenset(),
}


@dataclass(frozen=True)
class JoinResult:
    error: ErrorCode
    generation: int = -1
    protocol: str | None = None
    leader_id: str = ""
    member_id: str = ""
    members: tuple[tuple[str, bytes], ...] = ()


@dataclass(frozen=True)
class SyncResult:
    error: ErrorCode
    assignment: bytes = b""


@dataclass(eq=False)
class Member:
    member_id: str
    client_id: str
    client_host: str
    session_timeout_ms: int
    rebalance_timeout_ms: int
    protocols: list[tuple[str, bytes]]
    last_seen_ms: int
    assignment: bytes = b""
    join_waiter: asyncio.Future[JoinResult] | None = None
    sync_waiter: asyncio.Future[SyncResult] | None = None

    def metadata(self, protocol: str | None) -> bytes:
        for name, data in self.protocols:
            if name == protocol:
                return data
        return b""

    @property
    def waiting(self) -> bool:
        """Blocked in JoinGroup or SyncGroup; such members do not expire."""
        return any(
            w is not None and not w.done() for w in (self.join_waiter, self.sync_waiter)
        )


@dataclass(eq=False)
class Group:
    group_id: str
    state: GroupState = GroupState.EMPTY
    generation: int = 0
    protocol_type: str | None = None
    protocol: str | None = None
    leader_id: str | None = None
    members: dict[str, Member] = field(default_factory=dict)
    rebalance_deadline_ms: int = 0
    delay_until_ms: int = 0

    def transition(self, target: GroupState) -> None:
        if target not in _TRANSITIONS[self.state]:
            raise RuntimeError(
                f"group {self.group_id}: illegal transition "
                f"{self.state.value} -> {target.value}"
            )
        log.debug("group %s: %s -> %s", self.group_id, self.state.value, target.value)
        self.state = target

    def common_protocols(self, extra: Sequence[str] = ()) -> list[str]:
        """Protocols every member (and ``extra``, if given) supports, in the
        leader's order of preference."""
        names: list[str] | None = list(extra) if extra else None
        for member in self.members.values():
            mine = [name for name, _ in member.protocols]
            names = mine if names is None else [n for n in names if n in mine]
        leader = self.members.get(self.leader_id or "")
        if leader is not None and names is not None:
            order = [name for name, _ in leader.protocols]
            names.sort(key=lambda n: order.index(n) if n in order else len(order))
        return names or []


class GroupCoordinator:
    """All consumer groups of the broker."""

    def __init__(
        self,
        store: OffsetStore,
        config: GroupConfig,
        *,
        partition_exists: Callable[[str, int], bool],
        clock: Clock = monotonic_ms,
    ) -> None:
        self.store = store
        self.config = config
        self.partition_exists = partition_exists
        self.clock = clock
        self.groups: dict[str, Group] = {}
        self.closing = False
        self._store_lock = asyncio.Lock()
        self._ticker: asyncio.Task[None] | None = None

    # -- membership ---------------------------------------------------------

    async def join(
        self,
        group_id: str,
        member_id: str,
        *,
        client_id: str,
        client_host: str,
        protocol_type: str,
        protocols: Sequence[tuple[str, bytes]],
        session_timeout_ms: int,
        rebalance_timeout_ms: int,
    ) -> JoinResult:
        """Join (or rejoin) a group; returns once the rebalance completes."""
        if self.closing:
            return JoinResult(ErrorCode.BROKER_SHUTTING_DOWN)
        if not group_id:
            return JoinResult(ErrorCode.INVALID_GROUP_ID)
        lo = int(self.config.min_session_timeout * 1000)
        hi = int(self.config.max_session_timeout * 1000)
        if not lo <= session_timeout_ms <= hi:
            return JoinResult(ErrorCode.INVALID_SESSION_TIMEOUT)
        names = [name for name, _ in protocols]
        if not protocol_type or not names or len(set(names)) != len(names):
            return JoinResult(ErrorCode.INCONSISTENT_GROUP_PROTOCOL)
        group = self.groups.get(group_id)
        if group is None:
            if member_id:
                return JoinResult(ErrorCode.UNKNOWN_MEMBER_ID)
            group = self.groups[group_id] = Group(group_id)
        if member_id and member_id not in group.members:
            return JoinResult(ErrorCode.UNKNOWN_MEMBER_ID)
        if group.members and (
            protocol_type != group.protocol_type
            or not self._fits(group, member_id, names)
        ):
            return JoinResult(ErrorCode.INCONSISTENT_GROUP_PROTOCOL)
        now = self.clock()
        if member_id:
            member = group.members[member_id]
            if member.join_waiter is not None and not member.join_waiter.done():
                # A retried join supersedes the one still waiting.
                member.join_waiter.set_result(
                    JoinResult(ErrorCode.REBALANCE_IN_PROGRESS)
                )
            member.protocols = list(protocols)
            member.session_timeout_ms = session_timeout_ms
            member.rebalance_timeout_ms = rebalance_timeout_ms
            member.last_seen_ms = now
        else:
            if len(group.members) >= self.config.max_size:
                return JoinResult(ErrorCode.GROUP_MAX_SIZE_REACHED)
            member = Member(
                member_id=f"{client_id or 'member'}-{uuid.uuid4().hex[:16]}",
                client_id=client_id,
                client_host=client_host,
                session_timeout_ms=session_timeout_ms,
                rebalance_timeout_ms=rebalance_timeout_ms,
                protocols=list(protocols),
                last_seen_ms=now,
            )
            group.members[member.member_id] = member
            group.protocol_type = protocol_type
            if group.leader_id is None:
                group.leader_id = member.member_id
            log.info("group %s: member %s joined", group_id, member.member_id)
        waiter: asyncio.Future[JoinResult] = asyncio.get_running_loop().create_future()
        member.join_waiter = waiter
        if group.state is not GroupState.PREPARING_REBALANCE:
            self._prepare_rebalance(group, f"{member.member_id} joined")
        self._maybe_complete_join(group)
        return await waiter

    @staticmethod
    def _fits(group: Group, member_id: str, names: Sequence[str]) -> bool:
        others = Group(group.group_id, leader_id=group.leader_id)
        others.members = {k: v for k, v in group.members.items() if k != member_id}
        return not others.members or bool(others.common_protocols(names))

    def _prepare_rebalance(self, group: Group, reason: str) -> None:
        if group.state is GroupState.COMPLETING_REBALANCE:
            for member in group.members.values():
                _resolve(
                    member.sync_waiter, SyncResult(ErrorCode.REBALANCE_IN_PROGRESS)
                )
                member.sync_waiter = None
        now = self.clock()
        if group.state is GroupState.EMPTY:
            group.delay_until_ms = now + int(self.config.initial_rebalance_delay * 1000)
        else:
            group.delay_until_ms = now
        timeout = max(
            (m.rebalance_timeout_ms for m in group.members.values()), default=0
        )
        group.rebalance_deadline_ms = now + timeout
        group.transition(GroupState.PREPARING_REBALANCE)
        log.info("group %s: preparing rebalance (%s)", group.group_id, reason)

    def _maybe_complete_join(self, group: Group) -> None:
        if group.state is not GroupState.PREPARING_REBALANCE:
            return
        if self.clock() < group.delay_until_ms:
            return
        if all(m.join_waiter is not None for m in group.members.values()):
            self._complete_join(group)

    def _complete_join(self, group: Group) -> None:
        for member in list(group.members.values()):
            if member.join_waiter is None:
                log.info(
                    "group %s: member %s did not rejoin in time",
                    group.group_id,
                    member.member_id,
                )
                self._drop(group, member)
        group.generation += 1
        if not group.members:
            group.protocol = None
            group.protocol_type = None
            group.leader_id = None
            group.transition(GroupState.EMPTY)
            return
        if group.leader_id not in group.members:
            group.leader_id = next(iter(group.members))
        group.protocol = group.common_protocols()[0]
        group.transition(GroupState.COMPLETING_REBALANCE)
        now = self.clock()
        everyone = tuple(
            (m.member_id, m.metadata(group.protocol)) for m in group.members.values()
        )
        for member in group.members.values():
            member.assignment = b""
            member.last_seen_ms = now
            result = JoinResult(
                ErrorCode.NONE,
                group.generation,
                group.protocol,
                group.leader_id,
                member.member_id,
                everyone if member.member_id == group.leader_id else (),
            )
            _resolve(member.join_waiter, result)
            member.join_waiter = None
        log.info(
            "group %s: generation %d with %d member(s), protocol %s",
            group.group_id,
            group.generation,
            len(group.members),
            group.protocol,
        )

    def _drop(self, group: Group, member: Member) -> None:
        group.members.pop(member.member_id, None)
        _resolve(member.join_waiter, JoinResult(ErrorCode.UNKNOWN_MEMBER_ID))
        _resolve(member.sync_waiter, SyncResult(ErrorCode.UNKNOWN_MEMBER_ID))
        member.join_waiter = member.sync_waiter = None
        if group.leader_id == member.member_id:
            group.leader_id = next(iter(group.members), None)

    def _remove(self, group: Group, member: Member, reason: str) -> None:
        self._drop(group, member)
        log.info("group %s: member %s %s", group.group_id, member.member_id, reason)
        if group.state in (GroupState.STABLE, GroupState.COMPLETING_REBALANCE):
            self._prepare_rebalance(group, f"{member.member_id} {reason}")
        self._maybe_complete_join(group)

    async def sync(
        self,
        group_id: str,
        generation: int,
        member_id: str,
        assignments: dict[str, bytes],
    ) -> SyncResult:
        """Deliver assignments: the leader provides them, everyone receives."""
        group = self.groups.get(group_id)
        member = group.members.get(member_id) if group else None
        if group is None or member is None:
            return SyncResult(ErrorCode.UNKNOWN_MEMBER_ID)
        if generation != group.generation:
            return SyncResult(ErrorCode.ILLEGAL_GENERATION)
        if group.state is GroupState.PREPARING_REBALANCE:
            return SyncResult(ErrorCode.REBALANCE_IN_PROGRESS)
        member.last_seen_ms = self.clock()
        if group.state is GroupState.STABLE:
            return SyncResult(ErrorCode.NONE, member.assignment)
        if member_id == group.leader_id:
            for other in group.members.values():
                other.assignment = assignments.get(other.member_id, b"")
            group.transition(GroupState.STABLE)
            for other in group.members.values():
                _resolve(
                    other.sync_waiter, SyncResult(ErrorCode.NONE, other.assignment)
                )
                other.sync_waiter = None
            return SyncResult(ErrorCode.NONE, member.assignment)
        waiter: asyncio.Future[SyncResult] = asyncio.get_running_loop().create_future()
        _resolve(member.sync_waiter, SyncResult(ErrorCode.REBALANCE_IN_PROGRESS))
        member.sync_waiter = waiter
        return await waiter

    def heartbeat(self, group_id: str, generation: int, member_id: str) -> ErrorCode:
        """Keep a member's session alive and tell it whether to rejoin."""
        group = self.groups.get(group_id)
        member = group.members.get(member_id) if group else None
        if group is None or member is None:
            return ErrorCode.UNKNOWN_MEMBER_ID
        member.last_seen_ms = self.clock()
        if generation != group.generation:
            return ErrorCode.ILLEGAL_GENERATION
        if group.state is GroupState.PREPARING_REBALANCE:
            return ErrorCode.REBALANCE_IN_PROGRESS
        return ErrorCode.NONE

    def leave(self, group_id: str, member_id: str) -> ErrorCode:
        group = self.groups.get(group_id)
        member = group.members.get(member_id) if group else None
        if group is None or member is None:
            return ErrorCode.UNKNOWN_MEMBER_ID
        self._remove(group, member, "left")
        return ErrorCode.NONE

    # -- time ---------------------------------------------------------------

    def tick(self) -> None:
        """Expire silent members and finish rebalances that timed out."""
        now = self.clock()
        for group in list(self.groups.values()):
            for member in list(group.members.values()):
                if (
                    not member.waiting
                    and now - member.last_seen_ms > member.session_timeout_ms
                ):
                    self._remove(group, member, "session expired")
            if group.state is GroupState.PREPARING_REBALANCE:
                if now >= group.rebalance_deadline_ms:
                    self._complete_join(group)
                else:
                    self._maybe_complete_join(group)
            if (
                group.state is GroupState.EMPTY
                and not group.members
                and not self.store.group_offsets(group.group_id)
            ):
                group.transition(GroupState.DEAD)
                del self.groups[group.group_id]

    def start(self) -> None:
        """Run :meth:`tick` periodically until :meth:`shutdown`."""
        if self._ticker is None:
            self._ticker = asyncio.create_task(self._tick_loop(), name="mq-groups")

    async def _tick_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.check_interval)
            try:
                self.tick()
            except Exception:
                log.exception("group maintenance failed")

    async def shutdown(self) -> None:
        """Fail every waiting member and stop the timer."""
        self.closing = True
        if self._ticker is not None:
            self._ticker.cancel()
            await asyncio.gather(self._ticker, return_exceptions=True)
            self._ticker = None
        for group in self.groups.values():
            for member in group.members.values():
                _resolve(member.join_waiter, JoinResult(ErrorCode.BROKER_SHUTTING_DOWN))
                _resolve(member.sync_waiter, SyncResult(ErrorCode.BROKER_SHUTTING_DOWN))
            group.transition(GroupState.DEAD)
        self.groups.clear()

    # -- offsets ------------------------------------------------------------

    async def commit_offsets(
        self,
        group_id: str,
        generation: int,
        member_id: str,
        offsets: Sequence[tuple[str, int, int, str | None]],
    ) -> dict[tuple[str, int], ErrorCode]:
        """Store offsets, fencing members of stale generations.

        ``generation=-1`` with an empty ``member_id`` commits for a group
        without active members, as consumers using manual assignment do.
        """
        error = self._check_commit(group_id, generation, member_id)
        results: dict[tuple[str, int], ErrorCode] = {}
        accepted: list[tuple[str, int, int, str | None]] = []
        for topic, partition, offset, metadata in offsets:
            if error is not ErrorCode.NONE:
                results[topic, partition] = error
            elif not self.partition_exists(topic, partition):
                results[topic, partition] = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
            elif offset < 0:
                results[topic, partition] = ErrorCode.INVALID_REQUEST
            else:
                results[topic, partition] = ErrorCode.NONE
                accepted.append((topic, partition, offset, metadata))
        if accepted:
            async with self._store_lock:
                try:
                    await asyncio.to_thread(self.store.commit, group_id, accepted)
                except OSError as e:
                    log.warning("committing offsets of %s failed: %s", group_id, e)
                    for topic, partition, _, _ in accepted:
                        results[topic, partition] = ErrorCode.STORAGE_ERROR
        if accepted and group_id not in self.groups:
            self.groups[group_id] = Group(group_id)
        return results

    def _check_commit(
        self, group_id: str, generation: int, member_id: str
    ) -> ErrorCode:
        if not group_id:
            return ErrorCode.INVALID_GROUP_ID
        group = self.groups.get(group_id)
        if generation < 0 and not member_id:
            if group is not None and group.members:
                return ErrorCode.UNKNOWN_MEMBER_ID
            return ErrorCode.NONE
        member = group.members.get(member_id) if group else None
        if group is None or member is None:
            return ErrorCode.UNKNOWN_MEMBER_ID
        if generation != group.generation:
            return ErrorCode.ILLEGAL_GENERATION
        if group.state is GroupState.COMPLETING_REBALANCE:
            return ErrorCode.REBALANCE_IN_PROGRESS
        member.last_seen_ms = self.clock()
        return ErrorCode.NONE

    def fetch_offsets(
        self, group_id: str, partitions: Sequence[tuple[str, int]] | None
    ) -> dict[tuple[str, int], CommittedOffset | None]:
        """Committed offsets of ``partitions`` (all of the group's if None)."""
        if partitions is None:
            return dict(self.store.group_offsets(group_id))
        return {(t, p): self.store.get(group_id, t, p) for t, p in partitions}

    async def delete_group(self, group_id: str) -> ErrorCode:
        """Forget a group without members, including its committed offsets."""
        group = self.groups.get(group_id)
        if group is not None and group.members:
            return ErrorCode.GROUP_NOT_EMPTY
        if group is None and not self.store.group_offsets(group_id):
            return ErrorCode.GROUP_ID_NOT_FOUND
        async with self._store_lock:
            try:
                await asyncio.to_thread(self.store.delete_group, group_id)
            except OSError as e:
                log.warning("deleting offsets of %s failed: %s", group_id, e)
                return ErrorCode.STORAGE_ERROR
        group = self.groups.pop(group_id, None)
        if group is not None:
            group.transition(GroupState.DEAD)
        log.info("group %s deleted", group_id)
        return ErrorCode.NONE

    async def topic_deleted(self, topic: str) -> None:
        async with self._store_lock:
            await asyncio.to_thread(self.store.delete_topic, topic)

    def describe(self, group_id: str) -> Group | None:
        return self.groups.get(group_id)


def _resolve(waiter: asyncio.Future[T] | None, result: T) -> None:
    if waiter is not None and not waiter.done():
        waiter.set_result(result)
