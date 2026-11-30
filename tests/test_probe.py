"""Diagnostic PING probe tests.

Run:  python3 -m unittest discover -s tests -v   (from the repo root)
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402

from gateway.app import create_app  # noqa: E402
from gateway.core import (  # noqa: E402
    GatewayCore, ProbeBusy, ProbeNotFound, ProbeNotWaiting)
from receiver.server import ArchiveReceiver, make_control_app  # noqa: E402

KiB = 1024


async def wait_for(cond, timeout=5.0, interval=0.02):
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if cond():
            return True
        await asyncio.sleep(interval)
    return False


class Fixture:
    def __init__(self, cap=64 * KiB, old_delay_ms=0):
        self.cap = cap
        self.old_delay_ms = old_delay_ms

    async def __aenter__(self):
        self.old = ArchiveReceiver("receiver-old",
                                   process_delay_ms=self.old_delay_ms)
        self.new = ArchiveReceiver("receiver-new")
        self.old.start_worker()
        self.new.start_worker()
        self.srv_old = await asyncio.start_server(
            self.old.handle_connection, "127.0.0.1", 0)
        self.srv_new = await asyncio.start_server(
            self.new.handle_connection, "127.0.0.1", 0)
        port_old = self.srv_old.sockets[0].getsockname()[1]
        port_new = self.srv_new.sockets[0].getsockname()[1]
        self.core = GatewayCore(
            endpoints=[("receiver-old", "127.0.0.1", port_old),
                       ("receiver-new", "127.0.0.1", port_new)],
            staging_cap_bytes=self.cap)
        await self.core.start()
        return self

    async def __aexit__(self, *exc):
        await self.core.close()
        for srv in (self.srv_old, self.srv_new):
            srv.close()
            await srv.wait_closed()

    async def submit(self, doc_id, body):
        return await self.core.submit(doc_id, body)

    def find_rec(self, doc_id):
        for rec in self.core.records.values():
            if rec.doc_id == doc_id:
                return rec
        return None

    def rec_by_id(self, doc_id):
        rec = self.find_rec(doc_id)
        if rec is None:
            raise KeyError(doc_id)
        return rec


def body(tag, size=512):
    b = tag.encode()
    return (b * (size // len(b) + 1))[:size]


class ProbeTests(unittest.IsolatedAsyncioTestCase):

    async def test_probe_ack_reports_endpoint_stream_rtt(self):
        async with Fixture() as fx:
            await fx.old.set_withhold(True)
            task = asyncio.create_task(fx.submit("p1", body("p1")))
            self.assertTrue(await wait_for(
                lambda: len(fx.core.records) == 1
                and fx.rec_by_id("p1").state == "inflight"))
            rec = fx.rec_by_id("p1")

            res = await fx.core.probe(rec.seq, timeout=2.0)
            self.assertEqual(res["outcome"], "ack", res)
            self.assertEqual(res["endpoint"], "receiver-old")
            self.assertEqual(res["stream_id"], rec.stream_id)
            self.assertEqual(res["upload_seq"], rec.seq)
            self.assertIsNotNone(res["rtt_ms"])
            self.assertGreaterEqual(res["rtt_ms"], 0.0)

            # The upload's own result is unaffected by the probe.
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            up = await asyncio.wait_for(task, 5)
            self.assertEqual(up["status"], "archived")
            self.assertEqual(up["endpoint"], "receiver-old")

    async def test_probe_busy_on_same_connection(self):
        async with Fixture() as fx:
            await fx.old.set_withhold(True)
            task = asyncio.create_task(fx.submit("p1", body("p1")))
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and len(fx.core.records) == 1
                and fx.rec_by_id("p1").state == "inflight"))
            # Hold the receiver's next PING ACK so the first probe stays
            # in flight.
            await fx.old.set_hold_ping_ack(True, mode="next")
            first = asyncio.create_task(
                fx.core.probe(fx.rec_by_id("p1").seq, timeout=5.0))
            self.assertTrue(await wait_for(
                lambda: fx.core.active.probe is not None))
            with self.assertRaises(ProbeBusy):
                await fx.core.probe(fx.rec_by_id("p1").seq, timeout=1.0)
            # Busy must not leave a ledger entry behind.
            self.assertEqual(len(fx.core.probes), 1)

            await fx.old.release_ping_acks()
            res = await asyncio.wait_for(first, 5)
            self.assertEqual(res["outcome"], "ack", res)

            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            await asyncio.wait_for(task, 5)

    async def test_probe_after_goaway_measures_old_connection(self):
        async with Fixture(old_delay_ms=50) as fx:
            await fx.old.set_withhold(True)
            tasks = {f"g{i}": asyncio.create_task(fx.submit(f"g{i}", body(f"g{i}")))
                     for i in range(1, 5)}
            self.assertTrue(await wait_for(
                lambda: len(fx.core.records) == 4 and all(
                    r.state == "inflight" for r in fx.core.records.values())))
            # Let the old endpoint finish processing at least the lowest
            # stream (delay 50ms x items) before GOAWAY: that splits the
            # streams into "processed" (<= last, keeps waiting here) and
            # "not processed" (retransmitted).
            self.assertTrue(await wait_for(
                lambda: "g1" in fx.old.archives))
            by_stream = sorted(fx.core.records.values(),
                               key=lambda r: r.stream_id)
            cut = by_stream[0].stream_id
            old_rec = by_stream[0]          # <= last: stays on old conn
            await fx.old.send_goaway(last_stream_id=cut)
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and fx.core.active.endpoint_name == "receiver-new"))
            # Hold new receipts so "fresh" stays awaiting one on the new
            # connection (the probe needs a stream to measure against).
            await fx.new.set_withhold(True)
            fresh = asyncio.create_task(fx.submit("fresh", body("fresh")))
            self.assertTrue(await wait_for(
                lambda: "fresh" in fx.new.archives
                and fx.find_rec("fresh").state == "inflight"))

            old_conn = old_rec.conn
            self.assertEqual(old_conn.endpoint_name, "receiver-old")
            self.assertTrue(old_conn.draining)
            new_conn = fx.core.active
            self.assertEqual(new_conn.endpoint_name, "receiver-new")

            # Probe the draining old connection: PING must still work and
            # report the old endpoint + the package's own stream id.
            res_old = await fx.core.probe(old_rec.seq, timeout=2.0)
            self.assertEqual(res_old["outcome"], "ack", res_old)
            self.assertEqual(res_old["endpoint"], "receiver-old")
            self.assertEqual(res_old["stream_id"], old_rec.stream_id)

            # Probes on two different connections are independent: busy is
            # per connection, not global.
            new_rec = fx.rec_by_id("fresh")
            res_new = await fx.core.probe(new_rec.seq, timeout=2.0)
            self.assertEqual(res_new["outcome"], "ack", res_new)
            self.assertEqual(res_new["endpoint"], "receiver-new")
            self.assertEqual(res_new["stream_id"], new_rec.stream_id)

            # Upload results remain independent of the probe outcomes.
            await fx.new.set_withhold(False)
            await fx.new.release_receipts()
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            res = await asyncio.wait_for(tasks["g1"], 5)
            self.assertEqual(res["status"], "archived")
            self.assertEqual(res["endpoint"], "receiver-old")
            self.assertEqual((await asyncio.wait_for(
                fresh, 5))["status"], "archived")

    async def test_timeout_then_retry_does_not_take_stale_ack(self):
        async with Fixture() as fx:
            await fx.old.set_withhold(True)
            task = asyncio.create_task(fx.submit("p1", body("p1")))
            self.assertTrue(await wait_for(
                lambda: len(fx.core.records) == 1
                and fx.rec_by_id("p1").state == "inflight"))
            seq = fx.rec_by_id("p1").seq

            # Keep the receiver from ACKing at all during round 1.
            await fx.old.set_hold_ping_ack(True, mode="all")
            r1 = await fx.core.probe(seq, timeout=0.2)
            self.assertEqual(r1["outcome"], "timeout", r1)
            self.assertIsNone(r1["rtt_ms"])
            self.assertTrue(await wait_for(
                lambda: len(fx.old.held_ping_acks) == 1))

            # Round 2 starts before any ACK is released; the receiver keeps
            # holding, so round 2 gets no ACK of its own either.
            r2_task = asyncio.create_task(fx.core.probe(seq, timeout=0.3))
            self.assertTrue(await wait_for(
                lambda: len(fx.old.held_ping_acks) == 2))
            self.assertFalse(r2_task.done())

            # Release *one* ACK: it is the late round-1 one (oldest first).
            # It must be logged as stale against round 1 and must not
            # complete round 2.
            await fx.old.release_ping_ack_one()
            self.assertTrue(await wait_for(
                lambda: fx.old.ping_acks_released_total == 1))
            await asyncio.sleep(0.05)
            self.assertFalse(r2_task.done(),
                             "late round-1 ACK must not satisfy round 2")
            r2 = await asyncio.wait_for(r2_task, 5)
            self.assertEqual(r2["outcome"], "timeout", r2)

            # Release round 2's ACK too (and stop holding). It arrives
            # after round 2 timed out: again stale, never counted.
            await fx.old.set_hold_ping_ack(False)
            await fx.old.release_ping_acks()

            # Round 3, answered normally, still gets its own RTT.
            r3 = await fx.core.probe(seq, timeout=2.0)
            self.assertEqual(r3["outcome"], "ack", r3)
            self.assertIsNotNone(r3["rtt_ms"])

            ledger = fx.core.probe_results()
            self.assertEqual(ledger[str(r1["probe"])]["outcome"], "timeout")
            self.assertEqual(
                ledger[str(r1["probe"])]["late_acks_after_timeout"], 1)
            self.assertEqual(ledger[str(r2["probe"])]["outcome"], "timeout")
            self.assertEqual(
                ledger[str(r2["probe"])]["late_acks_after_timeout"], 1)
            self.assertEqual(ledger[str(r3["probe"])]["outcome"], "ack")

            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            await asyncio.wait_for(task, 5)

    async def test_probe_reports_disconnect(self):
        async with Fixture() as fx:
            await fx.old.set_withhold(True)
            task = asyncio.create_task(fx.submit("p1", body("p1")))
            self.assertTrue(await wait_for(
                lambda: len(fx.core.records) == 1
                and fx.rec_by_id("p1").state == "inflight"))
            await fx.old.set_hold_ping_ack(True, mode="all")
            probe_task = asyncio.create_task(
                fx.core.probe(fx.rec_by_id("p1").seq, timeout=5.0))
            self.assertTrue(await wait_for(
                lambda: fx.old.held_ping_acks))
            await fx.old.disconnect_all()
            res = await asyncio.wait_for(probe_task, 5)
            self.assertEqual(res["outcome"], "disconnected", res)
            self.assertIsNone(res["rtt_ms"])
            # Upload outcome is separate: connection loss -> unknown.
            up = await asyncio.wait_for(task, 5)
            self.assertEqual(up["status"], "unknown")

    async def test_probe_rejects_unknown_or_finished_upload(self):
        async with Fixture() as fx:
            with self.assertRaises(ProbeNotFound):
                await fx.core.probe(999, timeout=1.0)
            res = await fx.submit("done", body("done"))
            self.assertEqual(res["status"], "archived")
            with self.assertRaises(ProbeNotWaiting):
                await fx.core.probe(res["seq"], timeout=1.0)

    async def test_api_probe_and_control_endpoints(self):
        async with Fixture() as fx:
            app = create_app(fx.core)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://gw") as client:
                await fx.old.set_withhold(True)
                upload = asyncio.create_task(client.post(
                    "/docs", json={"id": "api", "body": "hello"}, timeout=30))
                self.assertTrue(await wait_for(
                    lambda: len(fx.core.records) == 1
                    and fx.rec_by_id("api").state == "inflight"))
                seq = fx.rec_by_id("api").seq

                resp = await client.post("/gateway/probe",
                                         json={"upload_seq": seq})
                self.assertEqual(resp.status_code, 200, resp.text)
                data = resp.json()
                self.assertEqual(data["outcome"], "ack")
                self.assertEqual(data["endpoint"], "receiver-old")
                self.assertEqual(data["stream_id"],
                                 fx.rec_by_id("api").stream_id)
                self.assertIn("rtt_ms", data)

                resp = await client.get("/gateway/probes")
                self.assertEqual(len(resp.json()["probes"]), 1)

                resp = await client.post("/gateway/probe",
                                         json={"upload_seq": 12345})
                self.assertEqual(resp.status_code, 404)

                await fx.old.set_withhold(False)
                await fx.old.release_receipts()
                result = await asyncio.wait_for(upload, 10)
                self.assertEqual(result.json()["status"], "archived")

                resp = await client.post(
                    "/gateway/probe", json={"upload_seq": seq})
                self.assertEqual(resp.status_code, 409)

                # Busy through the API.
                await fx.old.set_withhold(True)
                upload2 = asyncio.create_task(client.post(
                    "/docs", json={"id": "api2", "body": "x"}, timeout=30))
                self.assertTrue(await wait_for(
                    lambda: fx.find_rec("api2") is not None and fx.find_rec("api2").state == "inflight"))
                seq2 = fx.rec_by_id("api2").seq
                await fx.old.set_hold_ping_ack(True, mode="next")
                first = asyncio.create_task(client.post(
                    "/gateway/probe", json={"upload_seq": seq2,
                                            "timeout_ms": 5000}))
                self.assertTrue(await wait_for(
                    lambda: fx.core.active.probe is not None))
                busy = await client.post("/gateway/probe",
                                         json={"upload_seq": seq2})
                self.assertEqual(busy.status_code, 409, busy.text)
                self.assertEqual(busy.json()["detail"]["error"],
                                 "probe_busy")
                await fx.old.release_ping_acks()
                first_res = await asyncio.wait_for(first, 5)
                self.assertEqual(first_res.json()["outcome"], "ack")

                await fx.old.set_withhold(False)
                await fx.old.release_receipts()
                self.assertEqual((await asyncio.wait_for(
                    upload2, 10)).json()["status"], "archived")

    async def test_control_app_ping_hold_and_release_one(self):
        async with Fixture() as fx:
            control = make_control_app(fx.old)
            transport = httpx.ASGITransport(app=control)
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://ctl") as client:
                resp = await client.post("/control/ping/hold",
                                         json={"enabled": True})
                self.assertEqual(resp.status_code, 200)
                self.assertTrue(resp.json()["hold_ping_ack"])

                await fx.old.set_withhold(True)
                upload = asyncio.create_task(fx.submit("c1", body("c1")))
                self.assertTrue(await wait_for(
                    lambda: fx.find_rec("c1") is not None and fx.find_rec("c1").state == "inflight"))
                seq = fx.rec_by_id("c1").seq
                # The upload was already received/archived on the old conn
                # while its receipt is withheld: exactly the "waiting for a
                # receipt" case the probe targets.
                self.assertTrue(await wait_for(
                    lambda: "c1" in fx.old.archives))

                probe = asyncio.create_task(fx.core.probe(seq, timeout=5.0))
                self.assertTrue(await wait_for(
                    lambda: len(fx.old.held_ping_acks) == 1))

                resp = await client.post("/control/ping/release-one")
                self.assertEqual(resp.json()["released"], 1)
                res = await asyncio.wait_for(probe, 5)
                self.assertEqual(res["outcome"], "ack")

                resp = await client.post("/control/ping/release-one")
                self.assertEqual(resp.json()["released"], 0)

                # Receipts kept flowing while the ACK was held: the archive
                # happened normally.
                self.assertIn("c1", fx.old.archives)
                await fx.old.set_withhold(False)
                await fx.old.release_receipts()
                self.assertEqual((await asyncio.wait_for(
                    upload, 5))["status"], "archived")


if __name__ == "__main__":
    unittest.main()
