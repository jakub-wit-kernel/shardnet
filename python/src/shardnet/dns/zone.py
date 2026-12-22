# SPDX-License-Identifier: Apache-2.0
"""In-memory zones: RRsets by owner name, with consistency checks.

A :class:`Zone` maps each owner name to its RRsets. It also remembers
*empty non-terminals*: names with no data of their own that exist
because something lies below them (``b.example.`` when only
``a.b.example.`` has records). RFC 4592 makes them matter: they answer
NODATA rather than NXDOMAIN, and they stop wildcards above them from
matching.

:meth:`Zone.validate` reports the mistakes that make a zone unservable
or that resolvers reject: a missing or duplicated SOA, no apex NS,
CNAMEs next to other data, data hidden below a delegation, and
delegations to in-zone name servers that have no glue.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from .constants import RRClass, RRType, type_to_text
from .errors import ZoneError
from .message import ResourceRecord
from .name import Name
from .rdata import NS, SOA, Rdata
from .zonefile import ZoneReader

__all__ = ["RRset", "Zone", "load_zone"]

# Types allowed at and below a zone cut: the delegation itself, DS (which
# belongs to the parent) and address glue for the child's name servers.
_AT_CUT = frozenset({RRType.NS, RRType.DS, RRType.A, RRType.AAAA})
_BELOW_CUT = frozenset({RRType.A, RRType.AAAA})


@dataclass
class RRset:
    """Records sharing owner, type and class. All share one TTL."""

    name: Name
    rrtype: int
    rrclass: int
    ttl: int
    rdatas: list[Rdata] = field(default_factory=list)

    def records(
        self, owner: Name | None = None, ttl: int | None = None
    ) -> list[ResourceRecord]:
        """The RRset as records, optionally renamed (wildcard synthesis)."""
        name = self.name if owner is None else owner
        ttl = self.ttl if ttl is None else ttl
        return [
            ResourceRecord(name, self.rrtype, self.rrclass, ttl, rdata)
            for rdata in self.rdatas
        ]


class Zone:
    """The authoritative data for one zone (see the module docstring)."""

    def __init__(self, origin: Name, rrclass: int = RRClass.IN) -> None:
        self.origin = origin
        self.rrclass = rrclass
        self._nodes: dict[Name, dict[int, RRset]] = {}
        self._empty_non_terminals: set[Name] = set()

    @classmethod
    def from_records(
        cls, origin: Name, records: list[ResourceRecord], rrclass: int = RRClass.IN
    ) -> Zone:
        zone = cls(origin, rrclass)
        for rr in records:
            zone.add(rr)
        return zone

    def add(self, rr: ResourceRecord) -> None:
        """Add one record, merging it into its RRset.

        Duplicate rdata is dropped. RFC 2181 section 5.2 forbids TTLs
        that differ within an RRset; the lowest one wins.
        """
        if not rr.name.is_subdomain(self.origin):
            raise ZoneError(str(self.origin), [f"{rr.name} is outside the zone"])
        if rr.rrclass != self.rrclass:
            raise ZoneError(str(self.origin), [f"{rr.name} has the wrong class"])
        node = self._nodes.setdefault(rr.name, {})
        rrset = node.get(rr.rrtype)
        if rrset is None:
            node[rr.rrtype] = RRset(rr.name, rr.rrtype, rr.rrclass, rr.ttl, [rr.rdata])
        else:
            if rr.rdata not in rrset.rdatas:
                rrset.rdatas.append(rr.rdata)
            rrset.ttl = min(rrset.ttl, rr.ttl)
        if rr.name != self.origin:
            for ancestor in rr.name.parent().ancestors(self.origin):
                self._empty_non_terminals.add(ancestor)

    def get(self, name: Name, rrtype: int) -> RRset | None:
        node = self._nodes.get(name)
        return None if node is None else node.get(rrtype)

    def node(self, name: Name) -> Mapping[int, RRset] | None:
        """The RRsets owned by ``name``, or None if it owns none."""
        return self._nodes.get(name)

    def name_exists(self, name: Name) -> bool:
        """True if ``name`` owns data or is an empty non-terminal."""
        return name in self._nodes or name in self._empty_non_terminals

    @property
    def soa(self) -> RRset:
        rrset = self.get(self.origin, RRType.SOA)
        if rrset is None:
            raise ZoneError(str(self.origin), ["no SOA record at the apex"])
        return rrset

    @property
    def serial(self) -> int:
        rdata = self.soa.rdatas[0]
        return rdata.serial if isinstance(rdata, SOA) else 0

    def find_cut(self, name: Name) -> RRset | None:
        """The NS RRset of the highest delegation at or above ``name``."""
        if not name.is_subdomain(self.origin):
            return None
        path = list(name.ancestors(self.origin))
        for candidate in reversed(path[:-1]):  # top-down, skipping the apex
            ns = self.get(candidate, RRType.NS)
            if ns is not None:
                return ns
        return None

    def names(self) -> Iterator[Name]:
        return iter(self._nodes)

    def records(self) -> Iterator[ResourceRecord]:
        for node in self._nodes.values():
            for rrset in node.values():
                yield from rrset.records()

    def __len__(self) -> int:
        return sum(
            len(r.rdatas) for node in self._nodes.values() for r in node.values()
        )

    def to_text(self) -> str:
        """The zone as a master file that :func:`load_zone` reads back.

        The SOA comes first, then names in DNS order (compared from the
        rightmost label), each name's RRsets by type, owners and names in
        rdata relative to the origin.
        """
        lines = [f"$ORIGIN {self.origin}"]
        names = sorted(self._nodes, key=lambda n: tuple(reversed(n.key)))
        for name in names:
            node = self._nodes[name]
            for rrtype in sorted(node, key=lambda t: (t != RRType.SOA, t)):
                lines += [rr.to_text(self.origin) for rr in node[rrtype].records()]
        return "\n".join(lines) + "\n"

    def validate(self) -> list[str]:
        """Every consistency problem in the zone, in a stable order."""
        problems: list[str] = []
        apex = self._nodes.get(self.origin, {})
        soa = apex.get(RRType.SOA)
        if soa is None:
            problems.append("no SOA record at the apex")
        elif len(soa.rdatas) != 1:
            problems.append(f"{len(soa.rdatas)} SOA records at the apex")
        if RRType.NS not in apex:
            problems.append("no NS records at the apex")
        for name, node in self._nodes.items():
            problems += self._check_node(name, node)
        problems += self._check_glue()
        return problems

    def check(self) -> None:
        """Raise :class:`ZoneError` listing every problem, if there are any."""
        problems = self.validate()
        if problems:
            raise ZoneError(str(self.origin), problems)

    def _check_node(self, name: Name, node: Mapping[int, RRset]) -> list[str]:
        problems: list[str] = []
        if name != self.origin and RRType.SOA in node:
            problems.append(f"SOA record at {name}, which is not the apex")
        cname = node.get(RRType.CNAME)
        if cname is not None:
            if len(cname.rdatas) > 1:
                problems.append(f"{len(cname.rdatas)} CNAME records at {name}")
            others = sorted(type_to_text(t) for t in node if t != RRType.CNAME)
            if others:
                problems.append(f"CNAME at {name} next to {', '.join(others)}")
        cut = self.find_cut(name)
        if cut is not None:
            allowed = _AT_CUT if cut.name == name else _BELOW_CUT
            hidden = sorted(type_to_text(t) for t in node if t not in allowed)
            if hidden:
                problems.append(
                    f"{', '.join(hidden)} at {name} is hidden by the "
                    f"delegation at {cut.name}"
                )
        return problems

    def _check_glue(self) -> list[str]:
        problems: list[str] = []
        for name, node in self._nodes.items():
            ns = node.get(RRType.NS)
            if ns is None:
                continue
            for rdata in ns.rdatas:
                if not isinstance(rdata, NS) or not rdata.target.is_subdomain(
                    self.origin
                ):
                    continue
                target = rdata.target
                cut = self.find_cut(target)
                has_address = any(self.get(target, t) for t in _BELOW_CUT)
                if has_address:
                    continue
                if name != self.origin and target.is_subdomain(name):
                    problems.append(f"no glue for {target} (delegation of {name})")
                elif cut is None:
                    problems.append(f"name server {target} has no address records")
        return problems


def load_zone(
    path: Path, origin: Name | None = None, base_dir: Path | None = None
) -> Zone:
    """Read and validate a zone file.

    Without ``origin`` the file must set one with ``$ORIGIN``, and the
    zone's origin is the owner of its (single) SOA record. ``$INCLUDE`` is
    confined to ``base_dir``, by default the zone file's directory.
    """
    reader = ZoneReader(base_dir=path.parent if base_dir is None else base_dir)
    reader.read_file(path, origin)
    if origin is None:
        owners = [rr.name for rr in reader.records if rr.rrtype == RRType.SOA]
        if len(owners) != 1:
            raise ZoneError(
                str(path), [f"cannot tell the origin: {len(owners)} SOA records"]
            )
        origin = owners[0]
    zone = Zone.from_records(origin, reader.records)
    zone.check()
    return zone
