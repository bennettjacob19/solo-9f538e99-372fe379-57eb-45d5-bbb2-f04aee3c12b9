"""Cleartext HTTP/2 client connection used by the gateway.

One instance == one TCP connection to one receiver. All concurrent uploads
are multiplexed over it as h2 streams. The owning GatewayCore is notified
via callbacks: on_receipt / on_goaway / on_disconnect.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import dataclass

import h2.config
import h2.connection
import h2.events
import h2.exceptions
from h2.connection import ConnectionState

log = logging.getLogger("gateway.h2client")


class ProbeBusy(RuntimeError):
    """A probe is already in flight on this connection."""

    def __init__(self, endpoint_name: str, stream_id: int):
        self.endpoint_name = endpoint_name
        self.stream_id = stream_id
        super().__init__(
            f"connection to {endpoint_name} already has a PING probe in "
            f"flight (stream {stream_id}); retry after it finishes")


class ProbeUnavailable(RuntimeError):
    """The connection cannot carry a PING right now."""


@dataclass
class Probe:
    """One round of a PING probe on a connection."""

    token: bytes
    future: asyncio.Future
    stream_id: int
    started: float
    endpoint_name: str = ""


class H2ClientConnection:
    def __init__(self, core, endpoint_name: str, host: str, port: int,
                 endpoint_index: int, is_final_endpoint: bool):
        self.core = core
        self.endpoint_name = endpoint_name
        self.host = host
        self.port = port
        self.endpoint_index = endpoint_index
        self.is_final_endpoint = is_final_endpoint

        self.conn: h2.connection.H2Connection | None = None
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.streams: dict[int, object] = {}  # stream_id -> PackageRecord
        self.draining = False      # GOAWAY received: no new streams
        self.closed = False
        self.goaway_last: int | None = None

        self.probe: Probe | None = None   # at most one PING probe per conn
        self.ping_acks_received = 0
        self.stale_ping_acks = 0          # ACKs whose token matches no probe
        self._lock = asyncio.Lock()          # guards the h2 state machine
        self._window_event = asyncio.Event() # set on WINDOW_UPDATE / settings
        self._reader_task: asyncio.Task | None = None

    # ------------------------------------------------------------ lifecycle
    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(
            self.host, self.port)
        config = h2.config.H2Configuration(client_side=True,
                                           header_encoding="utf-8")
        self.conn = h2.connection.H2Connection(config=config)
        self.conn.initiate_connection()
        self.writer.write(self.conn.data_to_send())
        await self.writer.drain()
        self._reader_task = asyncio.create_task(self._read_loop())
        log.info("connected to %s (%s:%d)", self.endpoint_name,
                 self.host, self.port)

    @property
    def usable(self) -> bool:
        return not self.closed and not self.draining

    def describe(self) -> dict:
        probe = None
        if self.probe is not None:
            probe = {
                "stream_id": self.probe.stream_id,
                "pending": not self.probe.future.done(),
            }
        return {
            "endpoint": self.endpoint_name,
            "draining": self.draining,
            "closed": self.closed,
            "goaway_last_stream_id": self.goaway_last,
            "open_streams": sorted(self.streams),
            "probe": probe,
            "ping_acks_received": self.ping_acks_received,
            "stale_ping_acks": self.stale_ping_acks,
        }

    # ---------------------------------------------------------------- probe
    async def start_probe(self, stream_id: int) -> Probe:
        """Send one HTTP/2 PING on this connection (the "diagnostic probe").

        Allowed while draining (after GOAWAY): PING is a connection-level
        frame, and streams opened before GOAWAY are still being waited on
        here, so that is exactly the connection we must measure.
        """
        loop = asyncio.get_running_loop()
        async with self._lock:
            if self.closed:
                raise ProbeUnavailable(
                    f"connection to {self.endpoint_name} is closed")
            if self.probe is not None and not self.probe.future.done():
                raise ProbeBusy(self.endpoint_name, self.probe.stream_id)
            token = os.urandom(8)
            probe = Probe(token=token,
                          future=loop.create_future(),
                          stream_id=stream_id,
                          started=loop.time(),
                          endpoint_name=self.endpoint_name)
            try:
                self.conn.ping(token)
                self.writer.write(self.conn.data_to_send())
            except (ConnectionError, RuntimeError, h2.exceptions.H2Error) as exc:
                raise ProbeUnavailable(
                    f"cannot PING {self.endpoint_name}: {exc}") from exc
            self.probe = probe
        try:
            await self.writer.drain()
        except (ConnectionError, RuntimeError) as exc:
            self._finish_probe(probe, {
                "outcome": "disconnected",
                "rtt_ms": None,
                "note": f"send failed: {exc}",
            })
            raise ProbeUnavailable(
                f"cannot PING {self.endpoint_name}: {exc}") from exc
        return probe

    def clear_probe(self, probe: Probe):
        if self.probe is probe:
            self.probe = None

    def _finish_probe(self, probe: Probe, outcome: dict):
        self.clear_probe(probe)
        if not probe.future.done():
            probe.future.set_result(outcome)

    def fail_probe(self, note: str):
        """Resolve a pending probe as disconnected (connection went away)."""
        probe = self.probe
        if probe is not None:
            self._finish_probe(probe, {
                "outcome": "disconnected",
                "rtt_ms": None,
                "note": note,
            })

    def _on_ping_ack(self, ping_data: bytes):
        self.ping_acks_received += 1
        probe = self.probe
        if probe is not None and probe.token == ping_data:
            rtt_ms = (asyncio.get_running_loop().time() - probe.started) * 1000
            self._finish_probe(probe, {
                "outcome": "ack",
                "rtt_ms": round(rtt_ms, 3),
            })
            return
        # A late ACK from an earlier, already timed-out round (or traffic we
        # did not originate): never attribute it to the current probe.
        self.stale_ping_acks += 1
        self.core.on_stale_ping_ack(self, ping_data)
        log.info("stale PING ACK on %s: %s", self.endpoint_name,
                 ping_data.hex())

    # -------------------------------------------------------------- sending
    async def send_package(self, rec) -> int:
        """Send one package as a new stream; returns the stream id."""
        if self.closed or self.draining:
            raise RuntimeError(f"connection to {self.endpoint_name} unusable")
        body = rec.body
        async with self._lock:
            sid = self.conn.get_next_available_stream_id()
            headers = [
                (":method", "POST"),
                (":scheme", "http"),
                (":path", "/archive"),
                (":authority", f"{self.host}:{self.port}"),
                ("x-doc-id", rec.doc_id),
                ("content-length", str(len(body))),
            ]
            self.conn.send_headers(sid, headers, end_stream=(len(body) == 0))
            self.writer.write(self.conn.data_to_send())
            self.streams[sid] = rec
        rec.stream_id = sid
        rec.conn = self

        offset = 0
        while offset < len(body):
            sent = False
            async with self._lock:
                window = min(self.conn.local_flow_control_window(sid),
                             self.conn.max_outbound_frame_size)
                if window > 0:
                    chunk = body[offset:offset + window]
                    offset += len(chunk)
                    self.conn.send_data(sid, chunk,
                                        end_stream=(offset == len(body)))
                    self.writer.write(self.conn.data_to_send())
                    sent = True
                else:
                    # Clear under the lock: the reader sets the event under
                    # the same lock, so no wakeup can be missed.
                    self._window_event.clear()
            if not sent:
                await self._window_event.wait()
        await self.writer.drain()
        return sid

    # ------------------------------------------------------------- reading
    async def _read_loop(self):
        receipts = []
        ping_acks = []
        goaway = None
        try:
            while True:
                data = await self.reader.read(65535)
                if not data:
                    break
                receipts.clear()
                ping_acks.clear()
                async with self._lock:
                    events = self.conn.receive_data(data)
                    for event in events:
                        if isinstance(event, h2.events.ResponseReceived):
                            pass  # status headers; body carries the receipt
                        elif isinstance(event, h2.events.DataReceived):
                            self.conn.acknowledge_received_data(
                                event.flow_controlled_length, event.stream_id)
                            rec = self.streams.get(event.stream_id)
                            if rec is not None:
                                rec.receipt_buf.extend(event.data)
                        elif isinstance(event, h2.events.StreamEnded):
                            rec = self.streams.get(event.stream_id)
                            if rec is not None:
                                receipts.append(
                                    (event.stream_id, bytes(rec.receipt_buf)))
                        elif isinstance(event, h2.events.StreamReset):
                            rec = self.streams.get(event.stream_id)
                            if rec is not None:
                                receipts.append((event.stream_id, None))
                        elif isinstance(event, h2.events.PingAckReceived):
                            # Dispatch below, outside the h2 lock.
                            ping_acks.append(event.ping_data)
                        elif isinstance(event, h2.events.ConnectionTerminated):
                            goaway = event
                            # RFC 7540 §6.8: streams opened before GOAWAY may
                            # still complete on this connection. h2's state
                            # machine jumps to CLOSED on RECV_GOAWAY and would
                            # reject those late frames, so rewind it to
                            # CLIENT_OPEN; `self.draining` already prevents
                            # us from opening new streams here.
                            self.conn.state_machine.state = \
                                ConnectionState.CLIENT_OPEN
                        elif isinstance(event, (h2.events.WindowUpdated,
                                                h2.events.RemoteSettingsChanged)):
                            self._window_event.set()
                    out = self.conn.data_to_send()
                    if out:
                        self.writer.write(out)
                # Dispatch outside the h2 lock.
                for sid, payload in receipts:
                    self.core.on_receipt(self, sid, payload)
                for ping_data in ping_acks:
                    self._on_ping_ack(ping_data)
                if goaway is not None:
                    self.core.on_goaway(self, goaway.last_stream_id)
                    goaway = None
        except (ConnectionError, asyncio.IncompleteReadError) as exc:
            log.info("connection to %s broke: %s", self.endpoint_name, exc)
        finally:
            self.closed = True
            self.core.on_disconnect(self)

    async def close(self):
        try:
            if self.writer is not None:
                self.writer.close()
        except ConnectionError:
            pass
