# SPDX-License-Identifier: Apache-2.0
"""CIDR sets and address parsing used by access lists and trusted proxies."""

from __future__ import annotations

import ipaddress

import pytest

from shardnet.gateway.cidr import CidrSet, parse_ip


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("192.0.2.1", "192.0.2.1"),
        (" 192.0.2.1 ", "192.0.2.1"),
        ("192.0.2.1:8080", "192.0.2.1"),
        ("2001:db8::1", "2001:db8::1"),
        ("[2001:db8::1]", "2001:db8::1"),
        ("[2001:db8::1]:443", "2001:db8::1"),
        ("fe80::1%eth0", "fe80::1"),
        ("::ffff:192.0.2.7", "192.0.2.7"),
    ],
)
def test_parse_ip_accepts_peer_and_header_forms(text: str, expected: str) -> None:
    assert str(parse_ip(text)) == expected


@pytest.mark.parametrize(
    "text", ["", "unknown", "example.com", "_hidden", "[2001:db8::1", "[::1]x", "1.2.3"]
)
def test_parse_ip_rejects_non_addresses(text: str) -> None:
    assert parse_ip(text) is None


def test_ipv4_networks_of_several_lengths() -> None:
    nets = CidrSet(["10.0.0.0/8", "192.168.1.0/24", "203.0.113.9"])
    assert "10.255.0.1" in nets
    assert "192.168.1.200" in nets
    assert "192.168.2.1" not in nets
    assert "203.0.113.9" in nets
    assert "203.0.113.10" not in nets
    assert "11.0.0.1" not in nets


def test_ipv6_networks() -> None:
    nets = CidrSet(["2001:db8::/32", "fd00::1/128"])
    assert "2001:db8:ffff::1" in nets
    assert "[2001:db8::5]:80" in nets
    assert "2001:db9::1" not in nets
    assert "fd00::1" in nets
    assert "fd00::2" not in nets
    assert "10.0.0.1" not in nets


def test_mapped_addresses_match_ipv4_entries() -> None:
    nets = CidrSet(["192.0.2.0/24"])
    assert "::ffff:192.0.2.10" in nets
    assert ipaddress.ip_address("::ffff:192.0.2.10") in nets


def test_mapped_networks_are_folded_to_ipv4() -> None:
    nets = CidrSet(["::ffff:192.0.2.0/120"])
    assert "192.0.2.77" in nets
    assert list(nets) == ["192.0.2.0/24"]


def test_catch_all_networks() -> None:
    nets = CidrSet(["0.0.0.0/0", "::/0"])
    assert "8.8.8.8" in nets
    assert "2001:db8::1" in nets


def test_non_addresses_are_never_members() -> None:
    nets = CidrSet(["0.0.0.0/0"])
    assert "not-an-ip" not in nets
    assert 42 not in nets


@pytest.mark.parametrize("entry", ["10.0.0.1/8", "300.0.0.0/8", "10.0.0.0/33", "x"])
def test_bad_entries_are_rejected(entry: str) -> None:
    with pytest.raises(ValueError, match="invalid network"):
        CidrSet([entry])


def test_empty_set_is_falsy() -> None:
    assert not CidrSet()
    assert len(CidrSet(["10.0.0.0/8", "::1"])) == 2
