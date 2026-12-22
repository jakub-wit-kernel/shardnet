# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.errors import WireError
from shardnet.dns.name import ROOT, Name
from shardnet.dns.wire import MAX_POINTER, Reader, Writer


def test_integers_and_bytes() -> None:
    r = Reader(b"\x01\x02\x03\x04\x05\x06\x07\x08\x09")
    assert r.u8() == 1
    assert r.u16() == 0x0203
    assert r.u32() == 0x04050607
    assert r.read(1) == b"\x08"
    assert r.remaining() == 1
    assert r.rest() == b"\x09"
    assert r.remaining() == 0


@pytest.mark.parametrize("op", ["u8", "u16", "u32"])
def test_reads_past_the_end_raise_wire_error(op: str) -> None:
    r = Reader(b"")
    with pytest.raises(WireError, match="truncated"):
        getattr(r, op)()


def test_sub_reader_is_bounded_and_advances_parent() -> None:
    r = Reader(b"abcdef")
    sub = r.sub(3)
    assert r.pos == 3
    assert sub.read(3) == b"abc"
    with pytest.raises(WireError):
        sub.u8()
    with pytest.raises(WireError):
        r.sub(4)


def test_bad_bounds() -> None:
    with pytest.raises(WireError):
        Reader(b"abc", 2, 5)


def test_plain_name() -> None:
    r = Reader(b"\x03www\x07example\x03com\x00tail")
    assert r.name() == Name.from_text("www.example.com.")
    assert r.read(4) == b"tail"


def test_root_name() -> None:
    assert Reader(b"\x00").name() == ROOT


def test_compressed_name_resumes_after_pointer() -> None:
    data = b"\x07example\x03com\x00" + b"\x03www\xc0\x00" + b"!"
    r = Reader(data, pos=13)
    assert r.name() == Name.from_text("www.example.com.")
    assert r.read(1) == b"!"


def test_chained_pointers() -> None:
    # "com" at 0, "example" -> com at 5, "www" -> example at 15.
    data = b"\x03com\x00" + b"\x07example\xc0\x00" + b"\x03www\xc0\x05"
    assert Reader(data, pos=15).name().to_text() == "www.example.com."


def test_pointer_out_of_rdata_bounds_still_resolves_in_message() -> None:
    data = b"\x03com\x00" + b"\x01a\xc0\x00"
    assert Reader(data, pos=5, end=len(data)).name().to_text() == "a.com."


def test_self_pointer_is_a_loop() -> None:
    with pytest.raises(WireError, match="backwards"):
        Reader(b"\xc0\x00").name()


def test_two_pointer_loop() -> None:
    # Offset 2 points to 0, which points to 2 again.
    data = b"\xc0\x02\xc0\x00"
    with pytest.raises(WireError, match="backwards"):
        Reader(data, pos=2).name()


def test_label_then_pointer_back_into_itself() -> None:
    with pytest.raises(WireError, match="backwards"):
        Reader(b"\x01a\xc0\x00").name()


def test_forward_pointer_rejected() -> None:
    with pytest.raises(WireError, match="backwards"):
        Reader(b"\xc0\x05\x00\x00\x00\x01a\x00").name()


def test_pointer_past_the_end() -> None:
    data = b"\x00" * 4 + b"\xc0\x03"
    # Points backwards but lands on a zero byte: that is a valid root name.
    assert Reader(data, pos=4).name() == ROOT
    with pytest.raises(WireError):
        Reader(b"\x00\xff\xff", pos=1).name()


def test_truncated_pointer_and_label() -> None:
    with pytest.raises(WireError, match="pointer"):
        Reader(b"\xc0").name()
    with pytest.raises(WireError, match="label"):
        Reader(b"\x05ab").name()
    with pytest.raises(WireError, match="truncated name"):
        Reader(b"\x01a").name()


def test_label_must_fit_the_rdata_bound() -> None:
    data = b"\x03abc\x00"
    with pytest.raises(WireError):
        Reader(data, 0, 3).name()


@pytest.mark.parametrize("first", [0x40, 0x80])
def test_reserved_label_types(first: int) -> None:
    with pytest.raises(WireError, match="label type"):
        Reader(bytes([first, 0])).name()


def test_decoded_name_length_limit() -> None:
    label = b"\x3f" + b"x" * 63
    with pytest.raises(WireError, match="longer than 255"):
        Reader(label * 4 + b"\x00").name()


def test_pointer_chain_cannot_exceed_the_name_limit() -> None:
    # Each pointer adds a 63-octet label; the fourth label overflows.
    data = bytearray(b"\x00")
    prev = 0
    for _ in range(5):
        start = len(data)
        data += b"\x3f" + b"z" * 63 + bytes([0xC0 | (prev >> 8), prev & 0xFF])
        prev = start
    with pytest.raises(WireError, match="longer than 255"):
        Reader(bytes(data), pos=prev).name()


def test_writer_integers() -> None:
    w = Writer()
    w.u8(1)
    w.u16(0x0203)
    w.u32(0x04050607)
    w.write(b"x")
    w.patch_u16(1, 0xBEEF)
    assert w.getvalue() == b"\x01\xbe\xef\x04\x05\x06\x07x"
    assert len(w) == 8


def test_writer_compresses_repeated_suffixes() -> None:
    w = Writer()
    w.name(Name.from_text("www.example.com."))
    w.name(Name.from_text("mail.EXAMPLE.com."))
    w.name(Name.from_text("www.example.com."))
    data = w.getvalue()
    # 17 bytes, then "mail" + pointer to "example" (offset 4), then a pointer.
    assert data[17:] == b"\x04mail\xc0\x04\xc0\x00"
    r = Reader(data)
    names = [r.name().to_text() for _ in range(3)]
    assert names == ["www.example.com.", "mail.example.com.", "www.example.com."]


def test_compression_keeps_the_first_spelling() -> None:
    w = Writer()
    w.name(Name.from_text("Example.COM."))
    w.name(Name.from_text("example.com."))
    r = Reader(w.getvalue())
    r.name()
    assert r.name().to_text() == "Example.COM."


def test_uncompressed_names_are_not_pointer_targets() -> None:
    w = Writer()
    w.name(Name.from_text("srv.example."), compress=False)
    w.name(Name.from_text("srv.example."))
    w.name(Name.from_text("srv.example."), compress=False)
    data = w.getvalue()
    assert len(data) == 13 + 13 + 13
    assert b"\xc0" not in data


def test_root_name_encodes_as_one_zero_byte() -> None:
    w = Writer()
    w.name(ROOT)
    w.name(ROOT)
    assert w.getvalue() == b"\x00\x00"


def test_no_pointer_targets_beyond_14_bits() -> None:
    w = Writer()
    w.write(b"\x00" * (MAX_POINTER + 1))
    w.name(Name.from_text("far.example."))
    w.name(Name.from_text("far.example."))
    tail = w.getvalue()[MAX_POINTER + 1 :]
    assert tail == b"\x03far\x07example\x00" * 2


def test_rollback_forgets_names_written_after_the_mark() -> None:
    w = Writer()
    w.name(Name.from_text("a.example."))
    mark = w.mark()
    w.name(Name.from_text("b.other."))
    w.rollback(mark)
    w.name(Name.from_text("c.other."))
    data = w.getvalue()
    assert data[mark:] == b"\x01c\x05other\x00"
    r = Reader(data)
    assert [r.name().to_text(), r.name().to_text()] == ["a.example.", "c.other."]
