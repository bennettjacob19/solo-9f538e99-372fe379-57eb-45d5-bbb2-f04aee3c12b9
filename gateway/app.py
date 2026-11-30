"""Gateway HTTP API.

  POST /docs                upload one package: {"id": ..., "body": ...}
                            (body <= 8 KiB; set "body_base64": true for
                            binary). Responds when the archive result is
                            known: archived (with endpoint + receipt) or
                            unknown. 413 if the single package is too big.
  GET  /gateway/stats       staging current/peak/cap, connections, packages
  POST /gateway/probe       {"upload_seq": n, "timeout_ms"?: ms}
                            HTTP/2 PING on the connection carrying that
                            upload's awaited receipt (works post-GOAWAY).
  GET  /gateway/probes      probe ledger (all rounds, incl. late ACKs)
  GET  /gateway/overview    gateway stats + both receivers' archive stats

Run:  python -m gateway.app
Env:  ENDPOINTS=receiver-old@host:9001,receiver-new@host:9002
      CONTROL_URLS=receiver-old=http://host:19001,...
      STAGING_CAP_BYTES=65536  MAX_DOC_BYTES=8192  PORT=8000
"""

from __future__ import annotations

import base64
import binascii
import logging
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .core import (GatewayCore, ProbeBusy, ProbeNotFound, ProbeNotWaiting)
from .h2client import ProbeUnavailable

log = logging.getLogger("gateway.app")

MAX_DOC_BYTES = int(os.environ.get("MAX_DOC_BYTES", str(8 * 1024)))
PROBE_TIMEOUT_S = float(os.environ.get("PROBE_TIMEOUT_MS", "2000")) / 1000.0


class DocIn(BaseModel):
    id: str = Field(min_length=1, max_length=256)
    body: str = ""
    body_base64: bool = False


class ProbeIn(BaseModel):
    upload_seq: int = Field(ge=1)
    timeout_ms: int | None = Field(default=None, gt=0, le=120_000)


def parse_endpoints() -> list[tuple[str, str, int]]:
    raw = os.environ.get(
        "ENDPOINTS",
        "receiver-old@127.0.0.1:9001,receiver-new@127.0.0.1:9002")
    endpoints = []
    for item in raw.split(","):
        name, addr = item.strip().split("@", 1)
        host, port = addr.rsplit(":", 1)
        endpoints.append((name.strip(), host.strip(), int(port)))
    return endpoints


def parse_control_urls() -> dict[str, str]:
    raw = os.environ.get(
        "CONTROL_URLS",
        "receiver-old=http://127.0.0.1:19001,receiver-new=http://127.0.0.1:19002")
    urls = {}
    for item in raw.split(","):
        name, url = item.strip().split("=", 1)
        urls[name.strip()] = url.strip().rstrip("/")
    return urls


def create_app(core: GatewayCore | None = None) -> FastAPI:
    if core is None:
        core = GatewayCore(
            endpoints=parse_endpoints(),
            staging_cap_bytes=int(os.environ.get("STAGING_CAP_BYTES", "65536")))
    control_urls = parse_control_urls()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await core.start()
        yield
        await core.close()

    app = FastAPI(title="archive-gateway", docs_url=None, redoc_url=None,
                  lifespan=lifespan)

    @app.post("/docs", status_code=200)
    async def post_doc(doc: DocIn):
        if doc.body_base64:
            try:
                body = base64.b64decode(doc.body, validate=True)
            except (binascii.Error, ValueError):
                raise HTTPException(422, "body is not valid base64")
        else:
            body = doc.body.encode("utf-8")
        if len(body) > MAX_DOC_BYTES:
            raise HTTPException(
                413, f"package body {len(body)} bytes exceeds "
                     f"{MAX_DOC_BYTES} byte limit")
        if len(body) > core.cap:
            raise HTTPException(
                413, f"package body {len(body)} bytes can never fit the "
                     f"{core.cap} byte staging budget")
        try:
            return await core.submit(doc.id, body)
        except RuntimeError as exc:
            raise HTTPException(503, str(exc))

    @app.get("/gateway/stats")
    async def gateway_stats():
        return core.stats()

    @app.get("/gateway/probes")
    async def gateway_probes():
        return {"probes": core.probe_results()}

    @app.post("/gateway/probe")
    async def gateway_probe(req: ProbeIn):
        """PING the connection that is carrying the given upload's awaited
        receipt and report measured endpoint + stream (+ RTT on ACK).

        Can be called from the gateway ledger's upload seq after the
        operator has read it back (e.g. via GET /gateway/stats).  Works on
        a draining (post-GOAWAY) connection as well: that is where a package
        waiting for its receipt still lives.  The probe result is
        independent of the upload's own outcome.
        """
        timeout = (req.timeout_ms / 1000.0 if req.timeout_ms is not None
                   else PROBE_TIMEOUT_S)
        try:
            return await core.probe(req.upload_seq, timeout)
        except ProbeNotFound as exc:
            raise HTTPException(404, str(exc)) from exc
        except ProbeNotWaiting as exc:
            raise HTTPException(409, str(exc)) from exc
        except ProbeBusy as exc:
            raise HTTPException(409, {
                "error": "probe_busy",
                "endpoint": exc.endpoint_name,
                "probe_stream_id": exc.stream_id,
                "detail": str(exc),
            }) from exc
        except ProbeUnavailable as exc:
            raise HTTPException(409, {
                "error": "probe_unavailable",
                "detail": str(exc),
            }) from exc

    @app.post("/gateway/reset")
    async def gateway_reset():
        await core.reset()
        return core.stats()

    @app.get("/gateway/overview")
    async def gateway_overview():
        receivers = {}
        async with httpx.AsyncClient(timeout=5.0) as client:
            for name, url in control_urls.items():
                try:
                    resp = await client.get(f"{url}/stats")
                    receivers[name] = resp.json()
                except httpx.HTTPError as exc:
                    receivers[name] = {"error": str(exc)}
        return {"gateway": core.stats(), "receivers": receivers}

    return app


app = create_app()


def main():
    import uvicorn

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(name)s %(message)s")
    uvicorn.run(app, host=os.environ.get("HOST", "0.0.0.0"),
                port=int(os.environ.get("PORT", "8000")),
                log_level="info")


if __name__ == "__main__":
    main()
