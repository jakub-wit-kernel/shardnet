# SPDX-License-Identifier: Apache-2.0
"""The DNS service: zones and forwarding behind one UDP/TCP listener.

:class:`Dispatcher` decides who answers. Names inside a configured zone
are answered authoritatively; other recursive queries (RD set) go to the
forwarder when upstreams are configured; everything else is REFUSED,
so the server is never an open resolver by accident.

:class:`DnsService` wires the dispatcher to a :class:`.server.DnsServer`
and implements the shardnet ``Service`` protocol so ``run_service`` can
start it and drain it on SIGTERM. :meth:`DnsService.reload` re-reads
every zone file and swaps the new set in only if all of them load and
validate; a broken edit leaves the server answering from the old data.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path

from shardnet.common.log import get_logger

from .authority import Authority
from .cache import Cache
from .constants import Flag, Rcode
from .errors import DnsError
from .forwarder import Forwarder
from .message import Message
from .name import Name
from .ratelimit import RateLimiter
from .server import DEFAULT_UDP_PAYLOAD, MIN_UDP_PAYLOAD, DnsServer
from .transport import Server
from .zone import Zone, load_zone

__all__ = ["Dispatcher", "DnsConfig", "DnsService", "ZoneSource", "load_zones"]

log = get_logger("dns")


@dataclass(frozen=True)
class ZoneSource:
    """A zone file, with its origin if the file does not imply one."""

    path: Path
    origin: Name | None = None

    @classmethod
    def parse(cls, text: str) -> ZoneSource:
        """``FILE`` or ``ORIGIN=FILE``."""
        origin, sep, path = text.partition("=")
        if sep and origin:
            return cls(Path(path), Name.from_text(origin))
        return cls(Path(text))


def load_zones(sources: list[ZoneSource]) -> list[Zone]:
    """Load every zone; raises on the first file that fails."""
    zones = [load_zone(source.path, source.origin) for source in sources]
    origins = [zone.origin for zone in zones]
    duplicates = {str(o) for o in origins if origins.count(o) > 1}
    if duplicates:
        raise DnsError(f"zone given more than once: {', '.join(sorted(duplicates))}")
    return zones


class Dispatcher:
    """Routes each query to the authority, the forwarder or a refusal."""

    def __init__(
        self, authority: Authority, forwarder: Forwarder | None = None
    ) -> None:
        self.authority = authority
        self.forwarder = forwarder

    async def resolve(self, query: Message) -> Message:
        question = query.question
        if self.authority.find_zone(question.name, question.rrclass) is not None:
            return self.authority.answer(query)
        if self.forwarder is not None and Flag.RD in query.flags:
            return await self.forwarder.resolve(query)
        response = query.make_response()
        response.rcode = Rcode.REFUSED
        return response


@dataclass
class DnsConfig:
    host: str = "127.0.0.1"
    port: int = 53
    zones: list[ZoneSource] = field(default_factory=list)
    forwarders: list[Server] = field(default_factory=list)
    cache_size: int = 10000
    min_ttl: int = 0
    max_ttl: int = 86400
    max_negative_ttl: int = 3600
    upstream_timeout: float = 2.0
    randomize_case: bool = False
    udp_payload: int = DEFAULT_UDP_PAYLOAD
    tcp_idle_timeout: float = 10.0
    rate_limit: float = 0.0
    rate_burst: int | None = None


class DnsService:
    """Authoritative and/or forwarding DNS server (module docstring)."""

    def __init__(self, config: DnsConfig) -> None:
        if not config.zones and not config.forwarders:
            raise ValueError("configure at least one zone or one upstream")
        if not MIN_UDP_PAYLOAD <= config.udp_payload <= 0xFFFF:
            raise ValueError(f"udp_payload must be {MIN_UDP_PAYLOAD}..65535")
        self.config = config
        self.authority = Authority()
        self.forwarder: Forwarder | None = None
        if config.forwarders:
            cache = Cache(
                max_entries=config.cache_size,
                min_ttl=config.min_ttl,
                max_ttl=config.max_ttl,
                max_negative_ttl=config.max_negative_ttl,
            )
            self.forwarder = Forwarder(
                config.forwarders,
                cache=cache,
                timeout=config.upstream_timeout,
                randomize_case=config.randomize_case,
            )
        self.server = DnsServer(
            Dispatcher(self.authority, self.forwarder),
            config.host,
            config.port,
            udp_payload=config.udp_payload,
            tcp_idle_timeout=config.tcp_idle_timeout,
            rate_limiter=(
                RateLimiter(config.rate_limit, config.rate_burst)
                if config.rate_limit > 0
                else None
            ),
        )

    @property
    def port(self) -> int:
        return self.server.port

    async def start(self) -> None:
        self.authority.replace(load_zones(self.config.zones))
        for zone in self.authority.zones:
            log.info(
                "zone %s loaded, serial %d, %d records",
                zone.origin,
                zone.serial,
                len(zone),
            )
        await self.server.start()

    async def reload(self) -> bool:
        """Re-read all zone files; keep the old zones if any fails."""
        try:
            zones = await asyncio.to_thread(load_zones, self.config.zones)
        except (OSError, DnsError) as e:
            log.warning("zone reload failed, keeping the old zones: %s", e)
            return False
        self.authority.replace(zones)
        log.info("reloaded %d zone(s)", len(zones))
        return True

    async def stop(self, drain: float) -> None:
        await self.server.stop(drain)
        if self.forwarder is not None:
            await self.forwarder.close()
