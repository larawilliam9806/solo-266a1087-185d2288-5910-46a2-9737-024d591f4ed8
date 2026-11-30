"""Wire format for packets exchanged over the two simulated tunnels.

Every packet is a single UDP datagram.  The first byte is the magic ``0xA7``,
the second byte identifies the packet type:

====== ================================================================
kind   payload
====== ================================================================
0x01   probe,      sender -> center,  probe id (8 bytes) + padding
0x02   probe ack,  center -> sender,  probe id (8 bytes), accepted length (2)
0x03   data,       sender -> center,  batch id (2), nonce (4), count (2), records
0x04   data ack,   center -> sender,  batch id (2), confirmed record ids
====== ================================================================

A probe is padded to the exact length being tested, so the accepted length in
the ack is the real number of bytes that crossed the tunnel.

Data acks are **merged receipts**: the centre collects the record ids of one
batch arriving over one tunnel and hands the group to that tunnel within
120 ms of the group's first record, splitting the id list into as many
datagrams as the ceiling in force at handover requires.  The wire format
itself is unchanged — one datagram still carries one id list.

A datagram is **silently dropped** by a tunnel when its total size exceeds the
tunnel's configured payload ceiling (``limit``).  There is no fragmentation on
the wire; the sender is the only place where re-chunking happens.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field

MAGIC = 0xA7

PROBE = 0x01
PROBE_ACK = 0x02
DATA = 0x03
DATA_ACK = 0x04

HEADER = struct.Struct("!BB")
PROBE_HEADER = struct.Struct("!BBQ")  # magic, kind, probe id
PROBE_ACK_BODY = struct.Struct("!QH")  # probe id, accepted length
DATA_HEADER = struct.Struct("!BBHIH")  # magic, kind, batch id, nonce, count
DATA_ACK_HEADER = struct.Struct("!BBH")  # magic, kind, batch id
RECORD_ID = struct.Struct("!H")


class WireError(ValueError):
    """Raised when a datagram cannot be parsed."""


@dataclass(frozen=True)
class Probe:
    """A probe padded up to ``length`` bytes."""

    probe_id: int
    length: int | None = None

    def encode(self) -> bytes:
        base = PROBE_HEADER.pack(MAGIC, PROBE, self.probe_id)
        if self.length is None:
            return base
        if self.length < len(base):
            raise ValueError(f"probe length {self.length} is below header size")
        return base + b"\x00" * (self.length - len(base))

    @property
    def size(self) -> int:
        return self.length or PROBE_HEADER.size


@dataclass(frozen=True)
class ProbeAck:
    probe_id: int
    accepted_length: int

    def encode(self) -> bytes:
        return HEADER.pack(MAGIC, PROBE_ACK) + PROBE_ACK_BODY.pack(
            self.probe_id, min(self.accepted_length, 0xFFFF)
        )


@dataclass(frozen=True)
class Record:
    record_id: int
    payload: bytes

    def encode(self) -> bytes:
        return RECORD_ID.pack(self.record_id) + self.payload


@dataclass(frozen=True)
class DataPacket:
    batch_id: int
    nonce: int
    records: tuple[Record, ...] = field(default_factory=tuple)

    def encode(self) -> bytes:
        body = b"".join(r.encode() + b"\x00" for r in self.records)
        return DATA_HEADER.pack(
            MAGIC, DATA, self.batch_id, self.nonce & 0xFFFFFFFF, len(self.records)
        ) + body


@dataclass(frozen=True)
class DataAck:
    batch_id: int
    record_ids: tuple[int, ...]

    def encode(self) -> bytes:
        ids = b"".join(RECORD_ID.pack(rid) for rid in self.record_ids)
        return DATA_ACK_HEADER.pack(MAGIC, DATA_ACK, self.batch_id) + ids


def decode(data: bytes):
    """Decode one datagram into the matching packet dataclass."""
    if len(data) < HEADER.size:
        raise WireError("short packet")
    magic, kind = HEADER.unpack_from(data, 0)
    if magic != MAGIC:
        raise WireError("bad magic")

    if kind == PROBE:
        if len(data) < PROBE_HEADER.size:
            raise WireError("short probe")
        probe_id = PROBE_HEADER.unpack_from(data, 0)[2]
        return Probe(probe_id, len(data))

    if kind == PROBE_ACK:
        if len(data) != HEADER.size + PROBE_ACK_BODY.size:
            raise WireError("bad probe ack length")
        probe_id, accepted = PROBE_ACK_BODY.unpack_from(data, HEADER.size)
        return ProbeAck(probe_id, accepted)

    if kind == DATA:
        if len(data) < DATA_HEADER.size:
            raise WireError("short data packet")
        _, _, batch_id, nonce, count = DATA_HEADER.unpack_from(data, 0)
        off = DATA_HEADER.size
        records = []
        for _ in range(count):
            if len(data) < off + RECORD_ID.size:
                raise WireError("truncated record id")
            (rid,) = RECORD_ID.unpack_from(data, off)
            off += RECORD_ID.size
            end = data.find(b"\x00", off)
            if end < 0:
                raise WireError("unterminated record payload")
            records.append(Record(rid, data[off:end]))
            off = end + 1
        if off != len(data):
            raise WireError("trailing bytes")
        return DataPacket(batch_id, nonce, tuple(records))

    if kind == DATA_ACK:
        if len(data) < DATA_ACK_HEADER.size:
            raise WireError("short data ack")
        batch_id = DATA_ACK_HEADER.unpack_from(data, 0)[2]
        body = data[DATA_ACK_HEADER.size:]
        if len(body) % RECORD_ID.size:
            raise WireError("odd data ack body")
        ids = tuple(
            RECORD_ID.unpack_from(body, i)[0] for i in range(0, len(body), RECORD_ID.size)
        )
        return DataAck(batch_id, ids)

    raise WireError(f"unknown packet kind {kind:#x}")


# --------------------------- sizing helpers --------------------------- #

def record_wire_size(record: Record) -> int:
    """Bytes a single record occupies inside a data datagram."""
    return RECORD_ID.size + len(record.payload) + 1  # id + payload + NUL


def packet_size(records: tuple[Record, ...] | list[Record]) -> int:
    return DATA_HEADER.size + sum(record_wire_size(r) for r in records)
