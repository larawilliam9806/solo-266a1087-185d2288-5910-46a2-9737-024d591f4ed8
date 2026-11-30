"""In-process simulation of the scanner -> UDP tunnel -> sorting centre path.

Both "tunnels" are real UDP sockets on 127.0.0.1.  A tunnel is a one-way
concept in this simulation, but it applies its payload ceiling in both
directions (packets and their acks), which is how a real link behaves.

Design rules enforced here:

* a tunnel silently drops any datagram larger than its configured ceiling;
* a tunnel can hold (park) exactly the next probe or the next data receipt;
  a released packet is delivered later, unchanged;
* the sender never assumes a size passes: it probes with a padded probe and
  only sends data at a size that has been acknowledged;
* probe receipts are bound to the probe round/attempt that produced them;
  any late receipt is ignored and can never move the confirmed size;
* when a data packet times out, the sender re-probes and re-chunks only the
  records the centre has not confirmed yet;
* the centre registers each (batch, record) at most once, even if a resend
  arrives with different chunk boundaries;
* the centre does not ack every datagram on its own: record ids arriving in
  the same batch over the same tunnel are merged into one receipt, which is
  handed to that tunnel within ``ACK_MERGE_WINDOW`` of the group's first
  record.  The receipt is split against the ceiling in force at handover
  time, so lowering the ceiling mid-merge never strands a waiting id;
  retransmitted records are receipted again, a line switch still flushes the
  group through the tunnel the data arrived on, and starting a new batch or
  resetting discards receipts not yet handed to a tunnel.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

import protocol as wire
from tunnel import Endpoint, Runtime

log = logging.getLogger("sim")

# ------------------------------- constants ------------------------------- #

RECORD_PAYLOAD_SIZE = 40
MAX_RECORD_WIRE = wire.RECORD_ID.size + RECORD_PAYLOAD_SIZE + 1  # id + body + NUL
#: Smallest ceiling that can carry one whole record in one datagram.
MIN_LIMIT = wire.DATA_HEADER.size + MAX_RECORD_WIRE
MAX_LIMIT = 1200

DEFAULT_PRIMARY_LIMIT = 160
DEFAULT_BACKUP_LIMIT = 900
DEFAULT_BATCH_SIZE = 24
MAX_BATCH_SIZE = 120

PROBE_TIMEOUT = 0.20
PROBE_STEP_DELAY = 0.04
MAX_PROBE_STEPS = 13
SEND_GAP = 0.05
ACK_WAIT = 0.45
MAX_WAVES = 8
EVENT_LIMIT = 160
#: The centre hands a merged receipt to the tunnel within this many seconds
#: of the group's first record arriving.
ACK_MERGE_WINDOW = 0.120
#: Scheduling headroom so the handover lands strictly inside the window even
#: with event-loop jitter.
ACK_FLUSH_MARGIN = 0.005

STATUS_LABELS = {
    "idle": "待机",
    "probing": "探测包长中",
    "sending": "发送中",
    "retrying": "重新探测 / 补发中",
    "done": "完成",
    "failed": "失败",
}

KIND_LABELS = {
    "probe": "探包",
    "probe_ack": "探包回执",
    "data": "数据包",
    "data_ack": "数据回执",
}


def make_payload(record_id: int) -> bytes:
    base = f"R{record_id:03d}-SCAN".encode()
    return base.ljust(RECORD_PAYLOAD_SIZE, b"=")[:RECORD_PAYLOAD_SIZE]


# ------------------------------- structures ------------------------------ #


@dataclass
class Tunnel:
    key: str
    name: str
    limit: int
    hold_probe: bool = False
    hold_data_ack: bool = False
    stats: dict = field(default_factory=lambda: {})
    center_probe: Optional[Endpoint] = None
    center_data: Optional[Endpoint] = None

    def bump(self, key: str, amount: int = 1) -> None:
        self.stats[key] = self.stats.get(key, 0) + amount


@dataclass
class HeldPacket:
    id: int
    tunnel: Tunnel
    kind: str
    payload: bytes
    dest_port: int
    endpoint: Endpoint
    created: float


class Simulation:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.runtime = Runtime()
        self.runtime.start()

        self.edge = Endpoint(self.runtime, self._on_edge_datagram)
        self.edge.bind()

        self.tunnels: dict[str, Tunnel] = {
            "primary": Tunnel("primary", "主隧道", DEFAULT_PRIMARY_LIMIT),
            "backup": Tunnel("backup", "备隧道", DEFAULT_BACKUP_LIMIT),
        }
        for key, tunnel in self.tunnels.items():
            tunnel.center_probe = Endpoint(
                self.runtime, lambda data, t=tunnel: self._on_probe(t, data)
            )
            tunnel.center_data = Endpoint(
                self.runtime, lambda data, t=tunnel: self._on_data(t, data)
            )
            tunnel.center_probe.bind()
            tunnel.center_data.bind()

        self.active_tunnel = "primary"

        # sender state
        self.status = "idle"
        self.batch_id = 0
        self.batch_records: list[wire.Record] = []
        self.confirmed_ids: set[int] = set()
        self.confirmed_limit: Optional[int] = None
        self.confirmed_tunnel: Optional[str] = None
        self.wave_no = 0
        self.wave_packets = 0
        self.probes_sent = 0
        self.probes_acked = 0
        self.probes_timed_out = 0
        self.stale_probe_acks = 0
        self.data_acks_received = 0
        self.probe_round = 0
        self.probe_trace: list[dict] = []

        # centre state
        self.center_records: dict[tuple[int, int], dict] = {}
        self.center_packets = 0
        self.center_duplicates = 0
        self.center_bad_packets = 0
        # Merged receipts waiting to be handed to a tunnel, keyed by
        # (batch_id, tunnel key): {"ids": set[int], "first": monotonic,
        # "timer": TimerHandle | None}.
        self._ack_groups: dict[tuple[int, str], dict] = {}

        # internal async state
        self._task: Optional[asyncio.Task] = None
        self._task_kind: Optional[str] = None
        self._probe_current: Optional[int] = None
        self._probe_awaiting = False
        self._probe_results: dict[int, wire.ProbeAck] = {}
        self._next_probe_id = 1
        self._wake = asyncio.Event()
        self._held: list[HeldPacket] = []
        self._next_held_id = 1
        self._events: deque[dict] = deque(maxlen=EVENT_LIMIT)

        self._event("info", "联调台就绪，两条隧道已绑定 UDP 端口")

    # ------------------------------ utilities ------------------------------ #

    def _event(self, level: str, text: str) -> None:
        with self.lock:
            self._events.append(
                {"ts": time.time(), "level": level, "text": text}
            )

    def close(self) -> None:
        # Stop a still-running batch/probe task before tearing down the
        # sockets, so nothing is left pending on the loop.
        with contextlib.suppress(Exception):
            self.runtime.submit(self._stop_task(), timeout=2.0)
        self.edge.close()
        for tunnel in self.tunnels.values():
            if tunnel.center_probe is not None:
                tunnel.center_probe.close()
            if tunnel.center_data is not None:
                tunnel.center_data.close()

        async def _drain() -> None:
            await asyncio.sleep(0.05)

        with contextlib.suppress(Exception):
            self.runtime.submit(_drain(), timeout=2.0)
        self.runtime.stop()

    # ------------------------------- transmit ------------------------------ #

    def _transmit(
        self,
        endpoint: Endpoint,
        tunnel: Tunnel,
        payload: bytes,
        dest_port: int,
        kind: str,
    ) -> bool:
        """Push one datagram through a tunnel direction.

        Applies the ceiling first (silent drop), then the hold hook.
        """
        with self.lock:
            if len(payload) > tunnel.limit:
                tunnel.bump(f"{kind}_dropped")
                self._event(
                    "drop",
                    f"{tunnel.name}：{KIND_LABELS[kind]} {len(payload)}B 超过上限 "
                    f"{tunnel.limit}B，静默丢弃",
                )
                return False

            if kind == "probe" and tunnel.hold_probe:
                tunnel.hold_probe = False
                self._park(tunnel, kind, payload, dest_port, endpoint)
                return True
            if kind == "data_ack" and tunnel.hold_data_ack:
                tunnel.hold_data_ack = False
                self._park(tunnel, kind, payload, dest_port, endpoint)
                return True

            tunnel.bump(f"{kind}_sent")
        endpoint.send(payload, dest_port)
        return True

    def _park(
        self,
        tunnel: Tunnel,
        kind: str,
        payload: bytes,
        dest_port: int,
        endpoint: Endpoint,
    ) -> None:
        with self.lock:
            entry = HeldPacket(
                id=self._next_held_id,
                tunnel=tunnel,
                kind=kind,
                payload=payload,
                dest_port=dest_port,
                endpoint=endpoint,
                created=time.time(),
            )
            self._next_held_id += 1
            self._held.append(entry)
            tunnel.bump(f"{kind}_held")
            self._event(
                "hold",
                f"{tunnel.name}：暂扣 1 个{KIND_LABELS[kind]}（{len(payload)}B），等待放行",
            )

    # ------------------------------ receivers ------------------------------ #

    def _on_edge_datagram(self, data: bytes) -> None:
        try:
            packet = wire.decode(data)
        except wire.WireError:
            return
        if isinstance(packet, wire.ProbeAck):
            self._handle_probe_ack(packet)
        elif isinstance(packet, wire.DataAck):
            self._handle_data_ack(packet)

    def _on_probe(self, tunnel: Tunnel, data: bytes) -> None:
        try:
            packet = wire.decode(data)
        except wire.WireError:
            self.center_bad_packets += 1
            return
        if not isinstance(packet, wire.Probe):
            return
        with self.lock:
            tunnel.bump("probe_received")
            self._event(
                "rx",
                f"{tunnel.name}：中心收到探包 #{packet.probe_id}（{len(data)}B）",
            )
        ack = wire.ProbeAck(packet.probe_id, min(len(data), 0xFFFF))
        self._transmit(
            tunnel.center_probe,
            tunnel,
            ack.encode(),
            self.edge.port,
            "probe_ack",
        )

    def _on_data(self, tunnel: Tunnel, data: bytes) -> None:
        try:
            packet = wire.decode(data)
        except wire.WireError:
            with self.lock:
                self.center_bad_packets += 1
            return
        if not isinstance(packet, wire.DataPacket):
            return

        with self.lock:
            if not self.batch_records or packet.batch_id != self.batch_id:
                # A datagram from an earlier batch (or from before a reset) must
                # not repopulate the centre's ledger.
                return
            self.center_packets += 1
            tunnel.bump("data_received")
            registered = 0
            duplicates = 0
            for record in packet.records:
                key = (packet.batch_id, record.record_id)
                existing = self.center_records.get(key)
                if existing is not None:
                    existing["duplicates"] += 1
                    self.center_duplicates += 1
                    duplicates += 1
                else:
                    self.center_records[key] = {
                        "batch_id": packet.batch_id,
                        "record_id": record.record_id,
                        "preview": record.payload.decode("ascii", "replace"),
                        "first_seen": time.time(),
                        "duplicates": 0,
                        "chunk_nonce": packet.nonce,
                    }
                    registered += 1
            if registered or duplicates:
                tunnel.bump("records_registered", registered)
                self._event(
                    "rx",
                    f"{tunnel.name}：中心收到批 {packet.batch_id} 数据包，"
                    f"新登记 {registered} 条，重复忽略 {duplicates} 条",
                )
            # Every record id in the datagram — newly registered or a
            # retransmission — joins the merged receipt pending for this
            # (batch, tunnel); retransmitted records are receipted again.
            if packet.records:
                self._merge_ack_ids(
                    tunnel,
                    packet.batch_id,
                    [r.record_id for r in packet.records],
                )

    # --------------------------- merged receipts --------------------------- #

    @staticmethod
    def _ack_capacity(limit: int) -> int:
        """Record ids one receipt datagram can carry under ``limit`` bytes."""
        return max(1, (limit - wire.DATA_ACK_HEADER.size) // wire.RECORD_ID.size)

    def _merge_ack_ids(self, tunnel: Tunnel, batch_id: int, record_ids) -> None:
        """Add record ids to the pending merged receipt for (batch, tunnel).

        The group is handed to the tunnel within :data:`ACK_MERGE_WINDOW` of
        its first record, and it always leaves through the tunnel the data
        arrived on — even if the active line has switched since.
        """
        key = (batch_id, tunnel.key)
        group = self._ack_groups.get(key)
        if group is None:
            group = {"ids": set(), "first": time.monotonic(), "timer": None}
            self._ack_groups[key] = group
            # Thread-safe: _on_data runs on the loop thread, but the public
            # API can reach this from any thread.
            self.runtime.call(self._arm_ack_timer, key)
        group["ids"].update(record_ids)

    def _arm_ack_timer(self, key: tuple[int, str]) -> None:
        with self.lock:
            group = self._ack_groups.get(key)
            if group is None or group["timer"] is not None:
                return
            # Flush ahead of first-record + window by a small margin, so the
            # handover lands strictly inside ACK_MERGE_WINDOW.
            delay = max(
                0.0,
                ACK_MERGE_WINDOW - ACK_FLUSH_MARGIN - (time.monotonic() - group["first"]),
            )
            group["timer"] = self.runtime.loop.call_later(
                delay, self._flush_ack_group, key
            )

    def _flush_ack_group(self, key: tuple[int, str]) -> None:
        """Hand one (batch, tunnel) merged receipt to its tunnel.

        The datagrams are split against the ceiling in force *right now*, so
        a ceiling lowered while the group was merging never strands a waiting
        record id: every id still leaves in a receipt that fits.  A hold arms
        against exactly one packaged receipt, so only the first datagram of
        the flush can be parked.
        """
        with self.lock:
            group = self._ack_groups.pop(key, None)
            if group is None:
                return
            timer = group["timer"]
            if timer is not None:
                timer.cancel()
            ids = sorted(group["ids"])
            if not ids:
                return
            batch_id, tunnel_key = key
            tunnel = self.tunnels.get(tunnel_key)
            if tunnel is None or tunnel.center_data is None:
                return
            capacity = self._ack_capacity(tunnel.limit)
            parts = [
                tuple(ids[i : i + capacity]) for i in range(0, len(ids), capacity)
            ]
            self._event(
                "ok",
                f"{tunnel.name}：批 {batch_id} 合并回执 {len(ids)} 条记录号，"
                f"按当前上限 {tunnel.limit}B 分 {len(parts)} 份交给隧道",
            )
            payloads = [wire.DataAck(batch_id, part).encode() for part in parts]
        for payload in payloads:
            self._transmit(
                tunnel.center_data, tunnel, payload, self.edge.port, "data_ack"
            )

    def _clear_pending_acks(self) -> int:
        """Discard merged receipts not yet handed to a tunnel.

        Returns the number of waiting record ids dropped.  Used when a new
        batch starts and on reset: stale receipts must never reach the wire.
        The flush callback tolerates the missing group, so a timer that
        still fires afterwards is a no-op.
        """
        dropped = sum(len(group["ids"]) for group in self._ack_groups.values())
        for group in self._ack_groups.values():
            timer = group["timer"]
            if timer is not None:
                timer.cancel()
        self._ack_groups.clear()
        return dropped

    # ----------------------------- ack handling ---------------------------- #

    def _handle_probe_ack(self, ack: wire.ProbeAck) -> None:
        with self.lock:
            if self._probe_awaiting and ack.probe_id == self._probe_current:
                self._probe_results[ack.probe_id] = ack
                self._wake.set()
            else:
                self.stale_probe_acks += 1
                self._event(
                    "stale",
                    f"忽略迟到的探包回执 #{ack.probe_id}"
                    f"（当前等待 #{self._probe_current}），包长不变",
                )

    def _handle_data_ack(self, ack: wire.DataAck) -> None:
        with self.lock:
            if ack.batch_id != self.batch_id or not self.batch_records:
                self._event(
                    "stale", f"忽略过期数据回执（批 {ack.batch_id}）"
                )
                return
            valid = {
                rid for rid in ack.record_ids if rid in {r.record_id for r in self.batch_records}
            }
            newly = valid - self.confirmed_ids
            self.confirmed_ids |= valid
            self.data_acks_received += 1
            if newly:
                self._event(
                    "ok",
                    f"收到数据回执：批 {ack.batch_id} 新确认 {len(newly)} 条，"
                    f"累计 {len(self.confirmed_ids)}/{len(self.batch_records)}",
                )
            self._wake.set()

    # ------------------------------- probing ------------------------------- #

    def _new_probe_id(self) -> int:
        with self.lock:
            pid = self._next_probe_id
            self._next_probe_id += 1
            return pid

    async def _measure(self, tunnel: Tunnel) -> int:
        """Probe the tunnel and return the largest acknowledged datagram size.

        Probes are padded to the size under test, so an ack means "a datagram
        of exactly this many bytes crossed the tunnel".  The search starts by
        confirming the floor (:data:`MIN_LIMIT`, which always fits one record)
        and then bisects upwards.  Only an ack for the probe currently being
        awaited is accepted; every other receipt is stale and cannot move the
        confirmed size.
        """
        loop = asyncio.get_running_loop()
        with self.lock:
            self.probe_round += 1
            self.probe_trace = []
            # The sender deliberately does *not* read the configured ceiling:
            # it discovers the usable size by probing and observing what gets
            # acknowledged.  Oversized probes are silently dropped.
            upper = MAX_LIMIT

        async def attempt(size: int) -> bool:
            probe_id = self._new_probe_id()
            payload = wire.Probe(probe_id, size).encode()

            with self.lock:
                self._probe_current = probe_id
                self._probe_awaiting = True
                self._probe_results.pop(probe_id, None)
                self.probes_sent += 1
                self._wake.clear()

            self._transmit(
                self.edge,
                tunnel,
                payload,
                tunnel.center_probe.port,
                "probe",
            )
            if PROBE_STEP_DELAY:
                await asyncio.sleep(PROBE_STEP_DELAY)

            deadline = loop.time() + PROBE_TIMEOUT
            ack: Optional[wire.ProbeAck] = None
            while loop.time() < deadline:
                # Clear the wake flag *before* inspecting the result slot so an
                # ack that lands in between still leaves the flag set; a stale
                # flag only costs one early wake-up, which the loop tolerates.
                self._wake.clear()
                with self.lock:
                    ack = self._probe_results.pop(probe_id, None)
                    if ack is not None:
                        break
                try:
                    await asyncio.wait_for(
                        self._wake.wait(), timeout=max(0.0, deadline - loop.time())
                    )
                except asyncio.TimeoutError:
                    pass

            with self.lock:
                self._probe_awaiting = False
                ack = ack or self._probe_results.pop(probe_id, None)
                if ack is not None:
                    self.probes_acked += 1
                    self.probe_trace.append({"size": size, "ok": True})
                    self._event("ok", f"{tunnel.name}：探包 {size}B 收到回执，通过")
                    return True
                self.probes_timed_out += 1
                self.probe_trace.append({"size": size, "ok": False})
                self._event(
                    "warn",
                    f"{tunnel.name}：探包 {size}B 无回执，按更小包长继续探测",
                )
                return False

        try:
            # The floor is always supposed to fit one record; retry it a couple
            # of times because a probe can be parked or find a transient loss.
            base_ok = False
            for _ in range(3):
                if await attempt(MIN_LIMIT):
                    base_ok = True
                    break
            if not base_ok:
                self._event(
                    "error",
                    f"{tunnel.name}：连最小探包 {MIN_LIMIT}B 都无回执，本隧道不可用",
                )
                return 0

            lo = MIN_LIMIT
            hi = upper + 1
            steps = 0
            while hi - lo > 1 and steps < MAX_PROBE_STEPS:
                steps += 1
                mid = (lo + hi) // 2
                if await attempt(mid):
                    lo = mid
                else:
                    hi = mid
            return lo
        finally:
            with self.lock:
                self._probe_awaiting = False
                self._probe_current = None

    # ------------------------------- sending ------------------------------- #

    @staticmethod
    def chunk(records: list[wire.Record], limit: int) -> list[tuple[wire.Record, ...]]:
        """Pack records into datagrams that all fit ``limit``.

        Raises :class:`ValueError` if even a single record cannot fit: the
        sender must never emit a packet that is guaranteed to be dropped, and
        every record has to travel, so this is a hard failure rather than a
        silent skip.
        """
        packets: list[tuple[wire.Record, ...]] = []
        current: list[wire.Record] = []
        for record in sorted(records, key=lambda r: r.record_id):
            if wire.record_wire_size(record) + wire.DATA_HEADER.size > limit:
                raise ValueError(
                    f"记录 {record.record_id} 在包长 {limit}B 下装不下"
                )
            if current and wire.packet_size(current + [record]) > limit:
                packets.append(tuple(current))
                current = []
            current.append(record)
        if current:
            packets.append(tuple(current))
        return packets

    async def _run_batch(self, batch_id: int) -> None:
        all_records = list(self.batch_records)
        wave = 0
        try:
            while True:
                with self.lock:
                    if self.batch_id != batch_id:
                        return
                    pending = [
                        r for r in all_records if r.record_id not in self.confirmed_ids
                    ]
                    if not pending:
                        break
                    if wave >= MAX_WAVES:
                        self.status = "failed"
                        self._event(
                            "error",
                            f"补发 {MAX_WAVES} 轮后仍有 {len(pending)} 条未确认，停止",
                        )
                        return

                    wave += 1
                    self.wave_no = wave
                    self.status = "probing"
                    self._wake.clear()
                    tunnel = self.tunnels[self.active_tunnel]

                self._event(
                    "info",
                    f"第 {wave} 轮：在{tunnel.name}探测包长，待发/待补 {len(pending)} 条",
                )
                limit = await self._measure(tunnel)

                with self.lock:
                    if self.batch_id != batch_id:
                        return
                    self.confirmed_limit = limit
                    self.confirmed_tunnel = tunnel.key
                    pending = [
                        r for r in all_records if r.record_id not in self.confirmed_ids
                    ]
                    try:
                        packets = self.chunk(pending, limit)
                    except ValueError:
                        self.status = "failed"
                        self._event(
                            "error",
                            f"{tunnel.name} 确认包长 {limit}B 装不下单条记录，无法发送",
                        )
                        return
                    self.status = "sending" if wave == 1 else "retrying"
                    self.wave_packets += len(packets)
                    self._wake.clear()
                    self._event(
                        "info",
                        f"{tunnel.name}：确认包长 {limit}B，按新分包 {len(packets)} 个包"
                        f"发送 {len(pending)} 条（含补发）",
                    )

                for index, records in enumerate(packets):
                    with self.lock:
                        if (
                            self.batch_id != batch_id
                            or self.active_tunnel != tunnel.key
                        ):
                            break
                        nonce = (wave << 16) | index
                    packet = wire.DataPacket(batch_id, nonce, records)
                    self._transmit(
                        self.edge,
                        tunnel,
                        packet.encode(),
                        tunnel.center_data.port,
                        "data",
                    )
                    await asyncio.sleep(SEND_GAP)

                deadline = asyncio.get_running_loop().time() + ACK_WAIT
                while True:
                    with self.lock:
                        if self.batch_id != batch_id:
                            return
                        remaining = [
                            r
                            for r in all_records
                            if r.record_id not in self.confirmed_ids
                        ]
                        if not remaining:
                            break
                    timeout = deadline - asyncio.get_running_loop().time()
                    if timeout <= 0:
                        break
                    self._wake.clear()
                    try:
                        await asyncio.wait_for(
                            self._wake.wait(), timeout=min(0.05, timeout)
                        )
                    except asyncio.TimeoutError:
                        pass
                with self.lock:
                    remaining = [
                        r for r in all_records if r.record_id not in self.confirmed_ids
                    ]
                    if not remaining:
                        break
                    self._event(
                        "warn",
                        f"第 {wave} 轮有 {len(remaining)} 条未确认，重新探测包长后只补发这些记录",
                    )

            with self.lock:
                if self.batch_id == batch_id:
                    self.status = "done"
                    self._event(
                        "ok",
                        f"批 {batch_id} 完成：{len(self.confirmed_ids)}/{len(all_records)} 条已确认",
                    )
        except asyncio.CancelledError:
            raise

    async def _standalone_probe(self, tunnel: Tunnel) -> None:
        with self.lock:
            self.status = "probing"
            self._wake.clear()
        limit = await self._measure(tunnel)
        with self.lock:
            self.confirmed_limit = limit
            self.confirmed_tunnel = tunnel.key
            self._event("ok", f"{tunnel.name}：本轮确认包长 {limit}B")
            if self.batch_records and len(self.confirmed_ids) >= len(self.batch_records):
                self.status = "done"
            else:
                self.status = "idle"

    # -------------------------------- control ------------------------------ #

    async def _stop_task(self) -> None:
        task = self._task
        self._task = None
        self._task_kind = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    async def _begin_batch(self, batch_id: int) -> None:
        await self._stop_task()
        with self.lock:
            if self.batch_id != batch_id:
                return
        self._task = asyncio.create_task(self._run_batch(batch_id))
        self._task_kind = "batch"

    async def _do_switch(self, key: str) -> None:
        with self.lock:
            self.active_tunnel = key
            self.confirmed_limit = None
            self.confirmed_tunnel = None
            batch_id = self.batch_id
            batch_running = (
                self._task_kind == "batch"
                and self._task is not None
                and not self._task.done()
                and self.batch_records is not None
            )
            self._event(
                "info",
                f"切线到{self.tunnels[key].name}，重新探测包长",
            )
        await self._stop_task()
        if batch_running:
            with self.lock:
                self.status = "probing"
            self._task = asyncio.create_task(self._run_batch(batch_id))
            self._task_kind = "batch"
        else:
            self._task = asyncio.create_task(
                self._standalone_probe(self.tunnels[key])
            )
            self._task_kind = "probe"

    async def _do_reset(self) -> None:
        await self._stop_task()
        with self.lock:
            self.status = "idle"
            self.batch_records = []
            self.confirmed_ids = set()
            self.confirmed_limit = None
            self.confirmed_tunnel = None
            self.wave_no = 0
            self.wave_packets = 0
            self.probes_sent = 0
            self.probes_acked = 0
            self.probes_timed_out = 0
            self.stale_probe_acks = 0
            self.data_acks_received = 0
            self.probe_round = 0
            self.probe_trace = []
            self.center_records.clear()
            self.center_packets = 0
            self.center_duplicates = 0
            self.center_bad_packets = 0
            self._held.clear()
            dropped_acks = self._clear_pending_acks()
            self._probe_results.clear()
            self._probe_awaiting = False
            self._probe_current = None
            for tunnel in self.tunnels.values():
                tunnel.stats.clear()
                tunnel.hold_probe = False
                tunnel.hold_data_ack = False
            self._wake.clear()
            self._event("info", "已重置：记录、暂扣与统计清空，隧道上限保留")
            if dropped_acks:
                self._event(
                    "warn",
                    f"重置：丢弃 {dropped_acks} 条尚未交给隧道的旧回执",
                )

    # ------------------------------ public api ----------------------------- #

    def start_batch(self, size: int = DEFAULT_BATCH_SIZE) -> int:
        size = max(1, min(int(size), MAX_BATCH_SIZE))
        with self.lock:
            self.batch_id += 1
            batch_id = self.batch_id
            self.batch_records = [wire.Record(i, make_payload(i)) for i in range(1, size + 1)]
            self.confirmed_ids = set()
            self.confirmed_limit = None
            self.confirmed_tunnel = None
            self.wave_no = 0
            self.wave_packets = 0
            self.probes_sent = 0
            self.probes_acked = 0
            self.probes_timed_out = 0
            self.stale_probe_acks = 0
            self.data_acks_received = 0
            self.probe_round = 0
            self.probe_trace = []
            # Receipts of the previous batch that never reached a tunnel are
            # discarded, and the per-batch centre counters start over.
            dropped_acks = self._clear_pending_acks()
            self.center_packets = 0
            self.center_duplicates = 0
            self.status = "probing"
            self._event(
                "info",
                f"启动样例批次 #{batch_id}：{size} 条记录，经"
                f"{self.tunnels[self.active_tunnel].name}发送",
            )
            if dropped_acks:
                self._event(
                    "warn",
                    f"启动新批次：丢弃 {dropped_acks} 条尚未交给隧道的旧回执",
                )
        self.runtime.schedule(self._begin_batch(batch_id))
        return batch_id

    def switch_tunnel(self, key: str) -> None:
        if key not in self.tunnels:
            raise ValueError(f"未知隧道 {key}")
        self.runtime.schedule(self._do_switch(key))

    def set_limit(self, key: str, limit: int) -> None:
        if key not in self.tunnels:
            raise ValueError(f"未知隧道 {key}")
        limit = int(limit)
        if not MIN_LIMIT <= limit <= MAX_LIMIT:
            raise ValueError(f"上限必须在 {MIN_LIMIT}~{MAX_LIMIT} 字节之间")
        with self.lock:
            tunnel = self.tunnels[key]
            old = tunnel.limit
            tunnel.limit = limit
            self._event(
                "info",
                f"{tunnel.name}：载荷上限 {old}B -> {limit}B（立即生效，超限包静默丢弃）",
            )

    def arm_hold(self, key: str, kind: str) -> None:
        if key not in self.tunnels:
            raise ValueError(f"未知隧道 {key}")
        if kind not in ("probe", "data_ack"):
            raise ValueError("只能暂扣探包（probe）或数据回执（data_ack）")
        with self.lock:
            tunnel = self.tunnels[key]
            if kind == "probe":
                tunnel.hold_probe = True
                self._event("hold", f"{tunnel.name}：已待命，暂扣下一条探包")
            else:
                tunnel.hold_data_ack = True
                self._event("hold", f"{tunnel.name}：已待命，暂扣下一条数据回执")

    def cancel_hold(self, key: str, kind: str) -> None:
        if key not in self.tunnels:
            raise ValueError(f"未知隧道 {key}")
        with self.lock:
            tunnel = self.tunnels[key]
            if kind == "probe":
                tunnel.hold_probe = False
            elif kind == "data_ack":
                tunnel.hold_data_ack = False
            else:
                raise ValueError("未知暂扣类型")
            self._event("info", f"{tunnel.name}：取消暂扣待命")

    def release_holds(self, held_id: Optional[int] = None) -> None:
        self.runtime.schedule(self._release_holds(held_id))

    async def _release_holds(self, held_id: Optional[int]) -> None:
        with self.lock:
            if held_id is None:
                entries = list(self._held)
                self._held.clear()
            else:
                entries = [e for e in self._held if e.id == held_id]
                self._held = [e for e in self._held if e.id != held_id]
            if not entries:
                return
            for entry in entries:
                if len(entry.payload) > entry.tunnel.limit:
                    entry.tunnel.bump(f"{entry.kind}_dropped")
                    self._event(
                        "drop",
                        f"放行失败：{entry.tunnel.name} 当前上限 {entry.tunnel.limit}B "
                        f"小于{entry.kind} {len(entry.payload)}B，静默丢弃",
                    )
                    continue
                entry.tunnel.bump(f"{entry.kind}_sent")
                self._event(
                    "release",
                    f"放行 1 个{KIND_LABELS[entry.kind]}（{len(entry.payload)}B）"
                    f"到{entry.tunnel.name}",
                )
                entry.endpoint.send(entry.payload, entry.dest_port)
            self._wake.set()

    def reset(self) -> None:
        self.runtime.schedule(self._do_reset())

    # -------------------------------- snapshot ----------------------------- #

    def snapshot(self) -> dict:
        with self.lock:
            tunnels = []
            for key, tunnel in self.tunnels.items():
                tunnels.append(
                    {
                        "key": key,
                        "name": tunnel.name,
                        "limit": tunnel.limit,
                        "active": key == self.active_tunnel,
                        "hold_probe": tunnel.hold_probe,
                        "hold_data_ack": tunnel.hold_data_ack,
                        "held": sum(1 for e in self._held if e.tunnel.key == key),
                        "stats": dict(tunnel.stats),
                    }
                )

            records = sorted(
                self.center_records.values(),
                key=lambda r: (r["batch_id"], r["record_id"]),
            )

            return {
                "tunnels": tunnels,
                "active_tunnel": self.active_tunnel,
                "sender": {
                    "status": self.status,
                    "status_label": STATUS_LABELS.get(self.status, self.status),
                    "batch_id": self.batch_id if self.batch_records else 0,
                    "batch_size": len(self.batch_records),
                    "confirmed": len(self.confirmed_ids),
                    "confirmed_limit": self.confirmed_limit,
                    "confirmed_tunnel": self.confirmed_tunnel,
                    "wave": self.wave_no,
                    "wave_packets": self.wave_packets,
                    "probes_sent": self.probes_sent,
                    "probes_acked": self.probes_acked,
                    "probes_timed_out": self.probes_timed_out,
                    "stale_probe_acks": self.stale_probe_acks,
                    "data_acks": self.data_acks_received,
                    "probe_round": self.probe_round,
                    "probe_trace": list(self.probe_trace),
                },
                "center": {
                    "records": [
                        {
                            "batch_id": r["batch_id"],
                            "record_id": r["record_id"],
                            "preview": r["preview"],
                            "first_seen": r["first_seen"],
                            "duplicates": r["duplicates"],
                        }
                        for r in records
                    ],
                    "unique_records": len(records),
                    "packets": self.center_packets,
                    "duplicates": self.center_duplicates,
                    "bad_packets": self.center_bad_packets,
                    "pending_ack_ids": sum(
                        len(g["ids"]) for g in self._ack_groups.values()
                    ),
                },
                "held": [
                    {
                        "id": e.id,
                        "tunnel": e.tunnel.name,
                        "tunnel_key": e.tunnel.key,
                        "kind": e.kind,
                        "kind_label": KIND_LABELS[e.kind],
                        "size": len(e.payload),
                        "created": e.created,
                    }
                    for e in self._held
                ],
                "events": list(self._events)[-80:],
                "config": {
                    "min_limit": MIN_LIMIT,
                    "max_limit": MAX_LIMIT,
                    "default_batch": DEFAULT_BATCH_SIZE,
                    "max_batch": MAX_BATCH_SIZE,
                    "record_wire": MAX_RECORD_WIRE,
                    "ack_window_ms": int(ACK_MERGE_WINDOW * 1000),
                },
            }
