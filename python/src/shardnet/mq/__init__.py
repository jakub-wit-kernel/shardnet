# SPDX-License-Identifier: Apache-2.0
"""Persistent, log-structured message broker with topics and consumer groups.

The broker stores every topic partition as an append-only log split into
segment files, speaks a small length-prefixed binary protocol over TCP,
and coordinates consumer groups (join, sync, heartbeat, offset commits)
in the same process. Everything runs on one asyncio event loop and uses
only the standard library.

The modules form layers; each imports only from its own layer and the
ones listed before it:

* ``errors``, ``clock``, ``wire``, ``codec``, ``config``, ``schema``,
  ``messages``: error codes, primitive encodings, frames, settings, and
  the versioned request and response structures.
* ``records``, ``index``, ``segment``, ``log``: the record batch format
  and the on-disk partition log (segments, sparse index, recovery,
  retention).
* ``topics``, ``offsets``, ``coordinator``: topics and partitions for
  asyncio, the committed-offset store, and the group state machine.
* ``handlers``, ``broker``: the TCP server and one handler per API.
* ``client``, ``producer``, ``consumer``, ``admin``, ``assignors``,
  ``partitioner``: the client library.
* ``cli``: the ``shardnet mq`` command.

The names exported here are the stable entry points; see
``docs/mq.md`` for the protocol and configuration reference.
"""

from __future__ import annotations

from .admin import Admin, GroupInfo, MemberInfo, PartitionStats, TopicInfo
from .broker import Broker
from .config import BrokerConfig, FsyncPolicy, GroupConfig, TopicConfig
from .consumer import Consumer, ConsumerRecord, TopicPartition
from .errors import ErrorCode, MQError
from .producer import Producer, RecordMetadata
from .records import Header

__all__ = [
    "Admin",
    "Broker",
    "BrokerConfig",
    "Consumer",
    "ConsumerRecord",
    "ErrorCode",
    "FsyncPolicy",
    "GroupConfig",
    "GroupInfo",
    "Header",
    "MQError",
    "MemberInfo",
    "PartitionStats",
    "Producer",
    "RecordMetadata",
    "TopicConfig",
    "TopicInfo",
    "TopicPartition",
]
