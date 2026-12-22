# SPDX-License-Identifier: Apache-2.0
"""DNS toolkit on asyncio: codec, authoritative server, forwarder, client.

The package is layered bottom-up. :mod:`.name`, :mod:`.wire`,
:mod:`.rdata` and :mod:`.message` are a pure codec with no I/O. Zone
files are parsed by :mod:`.zonefile` into :class:`.zone.Zone` objects,
which :mod:`.authority` answers from. :mod:`.server` puts any query
handler on UDP and TCP sockets; :mod:`.forwarder` and :mod:`.client`
speak to other servers through :mod:`.transport`.
"""

from .authority import Authority
from .cache import Cache
from .client import Answer, NoAnswerError, NXDomainError, ResolveError, StubResolver
from .constants import Flag, Opcode, Rcode, RRClass, RRType
from .errors import DnsError, TextError, WireError, ZoneError, ZoneSyntaxError
from .forwarder import Forwarder
from .message import Edns, Message, Question, ResourceRecord
from .name import ROOT, Name, reverse_name
from .rdata import (
    AAAA,
    CAA,
    CNAME,
    MX,
    NS,
    OPT,
    PTR,
    SOA,
    SRV,
    TXT,
    A,
    GenericRdata,
    Rdata,
)
from .server import DnsServer, QueryHandler
from .service import DnsConfig, DnsService, ZoneSource
from .transport import QueryError, QueryTimeoutError, Server
from .zone import Zone, load_zone

__all__ = [
    "AAAA",
    "CAA",
    "CNAME",
    "MX",
    "NS",
    "OPT",
    "PTR",
    "ROOT",
    "SOA",
    "SRV",
    "TXT",
    "A",
    "Answer",
    "Authority",
    "Cache",
    "DnsConfig",
    "DnsError",
    "DnsServer",
    "DnsService",
    "Edns",
    "Flag",
    "Forwarder",
    "GenericRdata",
    "Message",
    "NXDomainError",
    "Name",
    "NoAnswerError",
    "Opcode",
    "QueryError",
    "QueryHandler",
    "QueryTimeoutError",
    "Question",
    "RRClass",
    "RRType",
    "Rcode",
    "Rdata",
    "ResolveError",
    "ResourceRecord",
    "Server",
    "StubResolver",
    "TextError",
    "WireError",
    "Zone",
    "ZoneError",
    "ZoneSource",
    "ZoneSyntaxError",
    "load_zone",
    "reverse_name",
]
