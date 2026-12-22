# SPDX-License-Identifier: Apache-2.0
"""Client address derivation from X-Forwarded-For behind trusted proxies."""

from __future__ import annotations

from shardnet.gateway.cidr import CidrSet
from shardnet.gateway.clientip import (
    MAX_FORWARDED_HOPS,
    client_address,
    forwarded_chain,
)

TRUSTED = CidrSet(["10.0.0.0/8", "2001:db8:ffff::/48"])


def test_untrusted_peer_is_the_client_whatever_the_header_says() -> None:
    assert client_address("198.51.100.7", ["1.2.3.4"], TRUSTED) == "198.51.100.7"


def test_no_trusted_proxies_ignores_the_header() -> None:
    assert client_address("10.0.0.1", ["1.2.3.4"], CidrSet()) == "10.0.0.1"


def test_trusted_peer_yields_the_last_untrusted_entry() -> None:
    header = ["203.0.113.5, 198.51.100.9, 10.1.1.1"]
    assert client_address("10.0.0.2", header, TRUSTED) == "198.51.100.9"


def test_spoofed_leftmost_entries_are_ignored() -> None:
    # The client prepended a fake address; the trusted proxy appended the real one.
    header = ["1.1.1.1", "198.51.100.9"]
    assert client_address("10.0.0.2", header, TRUSTED) == "198.51.100.9"


def test_all_trusted_chain_yields_the_leftmost_entry() -> None:
    assert client_address("10.0.0.2", ["10.9.9.9, 10.1.1.1"], TRUSTED) == "10.9.9.9"


def test_trusted_peer_without_header_is_the_client() -> None:
    assert client_address("10.0.0.2", [], TRUSTED) == "10.0.0.2"


def test_garbage_entry_stops_at_the_last_trusted_hop() -> None:
    header = ["198.51.100.9, unknown, 10.1.1.1"]
    assert client_address("10.0.0.2", header, TRUSTED) == "10.1.1.1"


def test_ipv6_and_ported_entries() -> None:
    header = ["[2001:db8::42]:5555, 2001:db8:ffff::1"]
    assert client_address("10.0.0.2", header, TRUSTED) == "2001:db8::42"


def test_mapped_peer_is_folded() -> None:
    assert (
        client_address("::ffff:10.0.0.2", ["198.51.100.1"], TRUSTED) == "198.51.100.1"
    )


def test_unparseable_or_missing_peer() -> None:
    assert client_address(None, [], TRUSTED) == "unknown"
    assert client_address("unix-peer", [], TRUSTED) == "unix-peer"


def test_chain_is_bounded_from_the_left() -> None:
    entries = [f"10.0.{i // 256}.{i % 256}" for i in range(MAX_FORWARDED_HOPS + 10)]
    chain = forwarded_chain([", ".join(entries)])
    assert len(chain) == MAX_FORWARDED_HOPS
    assert chain[-1] == entries[-1]
    # Every hop is trusted, so the walk ends at the leftmost kept entry.
    assert client_address("10.0.0.1", [", ".join(entries)], TRUSTED) == chain[0]


def test_empty_list_items_are_skipped() -> None:
    assert forwarded_chain([" , 1.2.3.4,, ", ""]) == ["1.2.3.4"]
