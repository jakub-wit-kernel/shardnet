# SPDX-License-Identifier: Apache-2.0
"""DNS toolkit on asyncio: codec, authoritative server, forwarder, client.

The package is layered bottom-up. :mod:`.name`, :mod:`.wire`,
:mod:`.rdata` and :mod:`.message` are a pure codec with no I/O. Zone
files are parsed by :mod:`.zonefile` into :class:`.zone.Zone` objects,
which :mod:`.authority` answers from. :mod:`.server` puts any query
handler on UDP and TCP sockets; :mod:`.forwarder` and :mod:`.client`
speak to other servers through :mod:`.transport`.
"""
