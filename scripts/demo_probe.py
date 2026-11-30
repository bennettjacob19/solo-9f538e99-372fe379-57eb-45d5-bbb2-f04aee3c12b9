#!/usr/bin/env python3
"""End-to-end demo of the diagnostic PING probe (two scenarios).

Assumes the stack is up via `docker compose up` or `scripts/run_local.sh`.

Scenario 1 -- old connection draining (GOAWAY):
    A few uploads are in flight on the shared h2 connection to receiver-old
    with receipts withheld.  receiver-old sends GOAWAY: streams above its
    last processed id are retransmitted to receiver-new, streams at or below
    it keep waiting for their receipt on the *old* connection.  Looking up
    such a package in the gateway ledger and calling the probe API sends a
    real HTTP/2 PING on that old connection; the API reports receiver-old
    and the package's stream id, plus the RTT once the ACK arrives.

Scenario 2 -- late ACK:
    With the receiver's drill holding the next PING ACK, a probe times out.
    A retry is then accepted (the first round is over), and a second probe
    on the same connection is rejected as busy while it runs.  Releasing the
    held ACK from round 1 is recorded as stale against round 1 and does not
    complete round 2; releasing round 2's own ACK does.  Upload receipts and
    other frames keep flowing the whole time, and the upload results are
    unaffected by any probe.

Usage: python3 scripts/demo_probe.py [--gateway URL] [--old URL] [--new URL]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time

import httpx

KiB = 1024


def make_body(tag: str, size: int) -> str:
    return (tag * (size // len(tag) + 1))[:size]


def show(title, obj):
    print(f"\n=== {title} ===")
    print(json.dumps(obj, indent=2, ensure_ascii=False))


async def wait_until(fn, what, timeout=20.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await fn():
            return
        await asyncio.sleep(0.1)
    raise TimeoutError(f"timed out waiting for: {what}")


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gateway", default="http://127.0.0.1:8000")
    ap.add_argument("--old", default="http://127.0.0.1:19001")
    ap.add_argument("--new", default="http://127.0.0.1:19002")
    args = ap.parse_args()
    run = str(int(time.time()))[-6:]

    async with httpx.AsyncClient() as client:
        await client.post(f"{args.gateway}/gateway/reset")
        for url in (args.old, args.new):
            await client.post(f"{url}/control/reset")

        async def stats():
            return (await client.get(
                f"{args.gateway}/gateway/stats")).json()

        async def probes():
            return (await client.get(
                f"{args.gateway}/gateway/probes")).json()["probes"]

        # ------------------------------------------ phase 1: drain + probe
        print(f"\n########## phase 1: probe the draining old connection "
              f"(run {run}) ##########")
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": True})
        specs = [(f"pr{run}-{i}", make_body(f"pkg{i}-", 2 * KiB))
                 for i in range(1, 5)]
        uploads = {doc_id: asyncio.create_task(client.post(
            f"{args.gateway}/docs",
            json={"id": doc_id, "body": body}, timeout=60))
            for doc_id, body in specs}

        async def all_inflight():
            s = await stats()
            return sum(1 for p in s["packages"].values()
                       if p["state"] == "inflight") >= 4

        await wait_until(all_inflight, "4 packages in flight")

        # Give receiver-old (150ms per item) time to process at least one
        # package, then GOAWAY with its default last_processed_stream_id.
        async def old_processed_one():
            s = (await client.get(f"{args.old}/stats")).json()
            return len(s["packages"]) >= 1
        await wait_until(old_processed_one, "receiver-old processed one")
        resp = await client.post(f"{args.old}/control/goaway", json={})
        print("GOAWAY:", resp.json())

        async def active_is_new():
            return (await stats())["active_endpoint"] == "receiver-new"
        await wait_until(active_is_new, "gateway failed over to new")

        s = await stats()
        draining = [p for p in s["packages"].values()
                    if p["endpoint"] == "receiver-old"
                    and p["state"] == "inflight"]
        assert draining, "no package left waiting on the old connection"
        target = draining[0]
        print(f"package {target['id']} (upload seq {target['seq']}, stream "
              f"{target['stream_id']}) is still awaiting its receipt on "
              f"receiver-old (gateway active endpoint is now "
              f"{s['active_endpoint']})")

        resp = await client.post(f"{args.gateway}/gateway/probe",
                                 json={"upload_seq": target["seq"]})
        print("probe on the draining old connection:", resp.json())
        p1 = resp.json()
        ok1 = (resp.status_code == 200 and p1["outcome"] == "ack"
               and p1["endpoint"] == "receiver-old"
               and p1["stream_id"] == target["stream_id"]
               and p1["rtt_ms"] is not None)

        # Old receipts are still withheld: that upload is still unresolved
        # even though the probe succeeded -- they are independent.
        print("upload still pending before probe release?",
              not uploads[target["id"]].done())

        # ----------------------------------------------- phase 2: late ACK
        print(f"\n########## phase 2: ACK held -> timeout -> stale ACK "
              f"-> retry ##########")
        await client.post(f"{args.old}/control/ping/hold",
                          json={"enabled": True, "mode": "next"})
        r1 = (await client.post(f"{args.gateway}/gateway/probe",
                                json={"upload_seq": target["seq"],
                                      "timeout_ms": 400})).json()
        print("round 1 (ACK held):", r1)
        ok2 = r1["outcome"] == "timeout" and r1["rtt_ms"] is None

        # Hold round 2's ACK as well, then start round 2.
        await client.post(f"{args.old}/control/ping/hold",
                          json={"enabled": True, "mode": "next"})
        round2 = asyncio.create_task(client.post(
            f"{args.gateway}/gateway/probe",
            json={"upload_seq": target["seq"], "timeout_ms": 5000}))

        async def two_held():
            s = (await client.get(f"{args.old}/stats")).json()
            return s["ping_ack_drill"]["held"] >= 2
        await wait_until(two_held, "two PING ACKs held at receiver-old")

        busy = await client.post(f"{args.gateway}/gateway/probe",
                                 json={"upload_seq": target["seq"]})
        print("second probe while one is in flight:", busy.status_code,
              busy.json())
        ok3 = busy.status_code == 409 and \
            busy.json()["detail"]["error"] == "probe_busy"

        # Release the oldest held ACK: that is round 1's late ACK.
        rel = (await client.post(f"{args.old}/control/ping/release-one")).json()
        await asyncio.sleep(0.2)
        print("released one held ACK (round 1):", rel,
              "| round 2 still pending:", not round2.done())
        ok4 = not round2.done()

        # Meanwhile receipts keep flowing: flipping withhold off lets the
        # old uploads finish archive results even though an ACK is held.
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": False})
        released = (await client.post(f"{args.old}/control/release")).json()
        old_upload_done = await asyncio.wait_for(
            uploads[target["id"]], 10)
        print("old withheld receipts released while an ACK was still held:",
              released, "| upload result:",
              old_upload_done.status_code, old_upload_done.json()["status"])
        ok5 = old_upload_done.json()["status"] == "archived" and ok4

        # Release round 2's own ACK.
        rel2 = (await client.post(f"{args.old}/control/ping/release-one")).json()
        r2 = (await asyncio.wait_for(round2, 10)).json()
        print("round 2 ACK released:", rel2, "| round 2:", r2)
        ok6 = r2["outcome"] == "ack" and r2["rtt_ms"] is not None

        ledger = await probes()
        show("probe ledger", ledger)
        late1 = ledger[str(r1["probe"])]["late_acks_after_timeout"]
        print(f"round 1: outcome={ledger[str(r1['probe'])]['outcome']}, "
              f"late ACKs attributed to it={late1}")
        print(f"round 2: outcome={ledger[str(r2['probe'])]['outcome']}, "
              f"late ACKs attributed to it="
              f"{ledger[str(r2['probe'])]['late_acks_after_timeout']}")
        ok7 = (ledger[str(r1["probe"])]["outcome"] == "timeout"
               and late1 == 1
               and ledger[str(r2["probe"])]["outcome"] == "ack"
               and ledger[str(r2["probe"])]["late_acks_after_timeout"] == 0)

        # All four uploads finish; probe results never altered them.
        results = {d: (await asyncio.wait_for(t, 20)).json()
                   for d, t in uploads.items()}
        show("upload results", results)
        ok8 = all(r["status"] == "archived" for r in results.values())
        ok8 &= results[target["id"]]["endpoint"] == "receiver-old"
        ok8 &= all(r["endpoint"] == "receiver-new"
                   for d, r in results.items() if d != target["id"])

        s = await stats()
        print(f"\nstaging current={s['staging']['current_bytes']}B "
              f"peak={s['staging']['peak_bytes']}B")
        ok8 &= s["staging"]["current_bytes"] == 0

        print("\nchecks:",
              {"draining probe ack": ok1,
               "timeout": ok2,
               "busy": ok3,
               "late ACK not attributed to retry": ok4,
               "receipts flow while ACK held": ok5,
               "retry ack": ok6,
               "ledger attribution": ok7,
               "uploads unaffected": ok8})
        if not all([ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8]):
            print("\nPROBE DEMO FAILED")
            sys.exit(1)
        print("\nPROBE DEMO OK")


if __name__ == "__main__":
    asyncio.run(main())
