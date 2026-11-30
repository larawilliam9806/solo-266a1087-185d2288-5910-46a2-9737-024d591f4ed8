"""Behavioural tests for the UDP tunnel simulation.

Each test spins up a fresh :class:`sim.Simulation` (real UDP sockets on
127.0.0.1) and drives it through the public API, exactly as the Flask routes
do.  Timing is real, so the assertions poll with generous deadlines.

Run:  python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import sim as simmod  # noqa: E402


def wait_for(predicate, timeout=12.0, interval=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("condition not met within %.1fs" % timeout)


class SimulationTest(unittest.TestCase):
    def setUp(self):
        self.sim = simmod.Simulation()
        self.addCleanup(self.sim.close)

    def snap(self):
        return self.sim.snapshot()

    def wait_status(self, statuses, timeout=15.0):
        if isinstance(statuses, str):
            statuses = {statuses}
        return wait_for(lambda: self.snap()["sender"]["status"] in statuses, timeout)

    # ------------------------------------------------------------------ #

    def test_basic_batch_completes_and_registers_each_record_once(self):
        self.sim.start_batch(24)

        def finished():
            s = self.snap()
            return s["sender"]["status"] == "done" and s["center"]["unique_records"] == 24

        wait_for(finished)
        s = self.snap()
        self.assertEqual(s["sender"]["confirmed"], 24)
        self.assertEqual(s["center"]["unique_records"], 24)
        # document numbers never repeat
        ids = sorted(r["record_id"] for r in s["center"]["records"])
        self.assertEqual(ids, list(range(1, 25)))
        self.assertGreater(s["sender"]["confirmed_limit"], 0)

    def test_every_data_packet_fits_confirmed_limit(self):
        self.sim.set_limit("primary", 60)
        self.sim.start_batch(12)
        wait_for(lambda: self.snap()["sender"]["status"] == "done")
        s = self.snap()
        self.assertEqual(s["center"]["unique_records"], 12)
        self.assertLessEqual(s["sender"]["confirmed_limit"], 60)
        # one record per packet at this ceiling
        self.assertEqual(s["center"]["packets"], 12)

    def test_switch_tunnel_reprobes_and_keeps_one_center_entry_per_record(self):
        self.sim.set_limit("primary", 100)
        self.sim.set_limit("backup", 700)
        self.sim.start_batch(40)

        wait_for(lambda: self.snap()["sender"]["probes_acked"] > 0)
        self.sim.switch_tunnel("backup")
        wait_for(lambda: self.snap()["sender"]["status"] == "done", timeout=20)

        s = self.snap()
        self.assertEqual(s["center"]["unique_records"], 40)
        self.assertEqual(s["active_tunnel"], "backup")
        self.assertEqual(s["sender"]["confirmed_tunnel"], "backup")
        self.assertGreater(s["sender"]["confirmed_limit"], 100)

    def test_hold_data_ack_forces_retry_without_duplicate_registration(self):
        self.sim.set_limit("primary", 120)
        self.sim.arm_hold("primary", "data_ack")
        self.sim.start_batch(16)

        wait_for(lambda: self.snap()["held"], timeout=10)
        s = self.snap()
        self.assertEqual(s["held"][0]["kind"], "data_ack")
        # Keep the receipt parked until the sender times out, re-probes and
        # resends the still-unconfirmed records.  That resend reaches records
        # the centre already registered, which must be ignored.
        wait_for(lambda: self.snap()["center"]["duplicates"] >= 2, timeout=20)

        held_id = self.snap()["held"][0]["id"]
        self.sim.release_holds(held_id)

        wait_for(lambda: self.snap()["sender"]["status"] == "done", timeout=20)
        s = self.snap()
        self.assertEqual(s["center"]["unique_records"], 16)
        self.assertEqual(s["sender"]["confirmed"], 16)

    def test_held_probe_is_stale_after_release_and_cannot_change_limit(self):
        self.sim.set_limit("primary", 400)
        self.sim.start_batch(30)
        wait_for(lambda: self.snap()["sender"]["probes_acked"] > 0, timeout=10)

        # Arm a hold, then cut the line: the next probe round gets parked.
        self.sim.arm_hold("primary", "probe")
        self.sim.switch_tunnel("primary")
        wait_for(lambda: self.snap()["held"], timeout=10)
        held = self.snap()["held"][0]
        self.assertEqual(held["kind"], "probe")

        wait_for(lambda: self.snap()["sender"]["status"] in ("sending", "retrying", "done"),
                 timeout=20)
        limit_before = self.snap()["sender"]["confirmed_limit"]
        self.assertIsNotNone(limit_before)

        # Release the old probe receipt; it must be ignored.
        self.sim.release_holds(held["id"])
        time.sleep(0.5)
        s = self.snap()
        self.assertEqual(s["sender"]["confirmed_limit"], limit_before)
        self.assertGreaterEqual(s["sender"]["stale_probe_acks"], 1)

        wait_for(lambda: self.snap()["sender"]["status"] == "done", timeout=30)
        self.assertEqual(self.snap()["center"]["unique_records"], 30)

    def test_oversize_data_is_silently_dropped_then_resent_at_new_limit(self):
        self.sim.set_limit("primary", 700)
        self.sim.start_batch(20)
        wait_for(lambda: self.snap()["sender"]["status"] == "sending", timeout=10)

        # Shrink the ceiling mid-flight: in-flight packets become oversized and
        # are dropped without any error.
        self.sim.set_limit("primary", 60)
        wait_for(lambda: self.snap()["sender"]["status"] == "done", timeout=30)

        s = self.snap()
        self.assertEqual(s["center"]["unique_records"], 20)
        self.assertLessEqual(s["sender"]["confirmed_limit"], 60)
        drops = sum(t["stats"].get("data_dropped", 0) for t in s["tunnels"])
        self.assertGreater(drops, 0)

    def test_switch_mid_retry_only_resends_unconfirmed_records(self):
        self.sim.set_limit("backup", 900)
        self.sim.set_limit("primary", 120)
        self.sim.start_batch(30)

        # Hold a receipt so part of the batch stays unconfirmed.
        wait_for(lambda: self.snap()["center"]["unique_records"] > 0, timeout=10)
        self.sim.arm_hold("primary", "data_ack")
        wait_for(lambda: self.snap()["held"], timeout=10)
        registered = self.snap()["center"]["unique_records"]
        self.assertLess(registered, 30)

        self.sim.switch_tunnel("backup")
        wait_for(lambda: self.snap()["sender"]["status"] == "done", timeout=20)

        s = self.snap()
        self.assertEqual(s["center"]["unique_records"], 30)
        self.assertEqual(s["sender"]["confirmed"], 30)
        self.assertLessEqual(s["center"]["duplicates"], 30)

    def test_tunnel_never_lets_packet_over_ceiling_through(self):
        # Direct check of the transmit guard, independent of chunking.
        tunnel = self.sim.tunnels["primary"]
        self.sim.set_limit("primary", 80)
        sent = self.sim._transmit(
            self.sim.edge, tunnel, b"x" * 81, 1, "data"
        )
        self.assertFalse(sent)
        self.assertEqual(tunnel.stats.get("data_dropped"), 1)

    def test_chunking_respects_limit_and_never_drops_a_record(self):
        records = [simmod.wire.Record(i, simmod.make_payload(i)) for i in range(1, 50)]
        for limit in (simmod.MIN_LIMIT, 64, 100, 333, 1200):
            packets = self.sim.chunk(records, limit)
            flat = [r.record_id for p in packets for r in p]
            self.assertEqual(sorted(flat), list(range(1, 50)))
            for p in packets:
                self.assertLessEqual(simmod.wire.packet_size(p), limit)

    # ----------------------- merged receipts ---------------------------- #

    def test_merged_receipts_at_160B_confirm_all_with_at_most_half_acks(self):
        # 全程 160B 主隧道、不暂扣：24 条样例记录全部确认，且发送端实收
        # 回执数不超过中心实收数据包数的一半。
        self.sim.set_limit("primary", 160)
        self.sim.start_batch(24)
        wait_for(lambda: self.snap()["sender"]["status"] == "done", timeout=25)

        s = self.snap()
        self.assertEqual(s["sender"]["confirmed"], 24)
        self.assertEqual(s["center"]["unique_records"], 24)
        self.assertEqual(s["center"]["pending_ack_ids"], 0)
        packets = s["center"]["packets"]
        acks = s["sender"]["data_acks"]
        self.assertEqual(packets, 8)  # 160B 每包装 3 条记录
        self.assertGreater(acks, 0)
        self.assertLess(acks, packets)  # 回执确实被合并了
        self.assertLessEqual(acks * 2, packets)

    def test_limit_lowered_during_merge_still_receipts_every_waiting_id(self):
        sim = self.sim
        sim.set_limit("primary", 160)
        sent = []
        original = sim._transmit

        def spy(endpoint, tunnel, payload, dest_port, kind):
            if kind == "data_ack":
                sent.append(bytes(payload))
            return original(endpoint, tunnel, payload, dest_port, kind)

        sim._transmit = spy
        primary = sim.tunnels["primary"]
        ids = list(range(1, 31))  # 30 个记录号：160B 下本可装成一份回执
        with sim.lock:
            sim._merge_ack_ids(primary, 9, ids)
        # 合并期间调低上限：回执交给隧道时必须按新上限拆分。
        sim.set_limit("primary", simmod.MIN_LIMIT)
        with sim.lock:
            sim._flush_ack_group((9, "primary"))

        self.assertGreater(len(sent), 1)
        for payload in sent:
            self.assertLessEqual(len(payload), simmod.MIN_LIMIT)
        got = []
        for payload in sent:
            got.extend(simmod.wire.decode(payload).record_ids)
        self.assertEqual(sorted(got), ids)

    def test_pending_receipt_flushes_on_arrival_tunnel_after_switch(self):
        sim = self.sim
        seen = []
        original = sim._transmit

        def spy(endpoint, tunnel, payload, dest_port, kind):
            if kind == "data_ack":
                seen.append(tunnel.key)
            return original(endpoint, tunnel, payload, dest_port, kind)

        sim._transmit = spy
        primary = sim.tunnels["primary"]
        with sim.lock:
            sim._merge_ack_ids(primary, 7, [1, 2, 3])
            sim.active_tunnel = "backup"  # 切线发生在回执交给隧道之前
            sim._flush_ack_group((7, "primary"))
        self.assertEqual(seen, ["primary"])

    def test_start_batch_clears_receipts_not_yet_handed_to_tunnel(self):
        sim = self.sim
        with sim.lock:
            sim.center_packets = 5
            sim._merge_ack_ids(sim.tunnels["primary"], sim.batch_id, [1, 2])
        self.assertEqual(self.snap()["center"]["pending_ack_ids"], 2)

        sim.start_batch(4)
        s = self.snap()
        self.assertEqual(s["center"]["pending_ack_ids"], 0)
        self.assertEqual(s["center"]["packets"], 0)  # 本批计数重新开始
        # 新批次在清掉旧回执后仍能正常跑完。
        wait_for(lambda: self.snap()["sender"]["status"] == "done", timeout=20)
        self.assertEqual(self.snap()["sender"]["confirmed"], 4)

    def test_reset_clears_receipts_not_yet_handed_to_tunnel(self):
        sim = self.sim
        with sim.lock:
            sim._merge_ack_ids(sim.tunnels["primary"], 3, [1, 2, 3])
        self.assertEqual(self.snap()["center"]["pending_ack_ids"], 3)

        sim.reset()
        wait_for(lambda: self.snap()["center"]["pending_ack_ids"] == 0)


class ProtocolTest(unittest.TestCase):
    def test_roundtrip_all_packet_types(self):
        probe = simmod.wire.Probe(7, 120)
        self.assertEqual(len(probe.encode()), 120)
        self.assertEqual(simmod.wire.decode(probe.encode()), simmod.wire.Probe(7, 120))

        ack = simmod.wire.ProbeAck(7, 120)
        self.assertEqual(simmod.wire.decode(ack.encode()), ack)

        packet = simmod.wire.DataPacket(
            3, 9, (simmod.wire.Record(1, b"abc"), simmod.wire.Record(2, b"de"))
        )
        self.assertEqual(simmod.wire.decode(packet.encode()), packet)

        dack = simmod.wire.DataAck(3, (1, 2))
        self.assertEqual(simmod.wire.decode(dack.encode()), dack)

    def test_rejects_garbage(self):
        for blob in (b"", b"\x00\x01", b"\xa7\xff", b"\xa7\x03" + b"\x00" * 3):
            with self.assertRaises(simmod.wire.WireError):
                simmod.wire.decode(blob)


if __name__ == "__main__":
    unittest.main(verbosity=2)
