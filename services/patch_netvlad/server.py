#!/usr/bin/env python3
"""Standalone HTTP service for Patch-NetVLAD street-view localization and geometric verification."""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import sys
import threading
from typing import Any
from urllib.parse import urlparse

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from engine import (
    PatchNetVLADEngine,
    ServiceInputError,
    decode_base64_image,
    parse_optional_float,
)

MAX_JSON_BODY_BYTES = int(os.environ.get("PATCH_NETVLAD_MAX_BODY_BYTES", str(128 * 1024 * 1024)))


def make_handler(engine: Any):
    class PatchNetVLADHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            sys.stdout.write(f"[patch-netvlad] {self.address_string()} - {format % args}\n")
            sys.stdout.flush()

        def _send_json(self, status: int, data: dict[str, Any]) -> None:
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            raw_len = self.headers.get("Content-Length")
            if raw_len is None:
                raise ServiceInputError("Missing Content-Length header")
            try:
                length = int(raw_len)
            except ValueError as exc:
                raise ServiceInputError("Invalid Content-Length header") from exc
            if length <= 0:
                raise ServiceInputError("Empty request body")
            if length > MAX_JSON_BODY_BYTES:
                raise OverflowError(f"Request body exceeds limit ({MAX_JSON_BODY_BYTES // (1024 * 1024)} MB)")
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except Exception as exc:
                raise ServiceInputError(f"Invalid JSON payload: {exc}") from exc
            if not isinstance(data, dict):
                raise ServiceInputError("JSON body must be an object")
            return data

        def do_GET(self) -> None:
            path = urlparse(self.path).path
            try:
                if path == "/health":
                    self._send_json(200, engine.health())
                    return
                if path == "/gallery":
                    items = engine.list_gallery()
                    self._send_json(200, {"count": len(items), "items": items})
                    return
                self._send_json(404, {"error": f"Not found: {path}"})
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})

        def do_POST(self) -> None:
            path = urlparse(self.path).path
            try:
                body = self._read_json_body()
                if path == "/localize":
                    img_b64 = body.get("image_base64")
                    if not img_b64:
                        raise ServiceInputError("image_base64 is required")
                    raw_bytes = decode_base64_image(img_b64)
                    top_k = int(body.get("top_k", 3))
                    include_vis = bool(body.get("include_vis", True))
                    result = engine.localize(raw_bytes, top_k=top_k, include_vis=include_vis)
                    self._send_json(200, result)
                    return

                if path == "/rerank":
                    img_b64 = body.get("query_image_base64") or body.get("image_base64")
                    if not img_b64:
                        raise ServiceInputError("query_image_base64 is required")
                    raw_bytes = decode_base64_image(img_b64)
                    candidates = body.get("candidates")
                    top_k = body.get("top_k")
                    if top_k is not None:
                        top_k = int(top_k)
                    include_vis = bool(body.get("include_vis", True))
                    result = engine.rerank(raw_bytes, candidates, top_k=top_k, include_vis=include_vis)
                    self._send_json(200, result)
                    return

                if path == "/match_pair":
                    q_b64 = body.get("query_image_base64")
                    r_b64 = body.get("reference_image_base64")
                    if not q_b64 or not r_b64:
                        raise ServiceInputError("query_image_base64 and reference_image_base64 are required")
                    result = engine.match_pair(
                        decode_base64_image(q_b64),
                        decode_base64_image(r_b64),
                        query_label=str(body.get("query_label") or "Query")[:80],
                        reference_label=str(body.get("reference_label") or "Reference")[:80],
                        include_vis=bool(body.get("include_vis", True)),
                    )
                    self._send_json(200, result)
                    return

                if path == "/gallery/add":
                    img_b64 = body.get("image_base64")
                    if not img_b64:
                        raise ServiceInputError("image_base64 is required")
                    raw_bytes = decode_base64_image(img_b64)
                    place_name = str(body.get("place_name") or "").strip()
                    lat = parse_optional_float(body.get("latitude", body.get("lat")), -90.0, 90.0, "latitude")
                    lon = parse_optional_float(body.get("longitude", body.get("lon")), -180.0, 180.0, "longitude")
                    note = str(body.get("note") or "")
                    ref_id = body.get("id") or body.get("ref_id")
                    result = engine.add_reference(
                        raw_bytes,
                        place_name=place_name,
                        lat=lat,
                        lon=lon,
                        note=note,
                        ref_id=str(ref_id) if ref_id is not None else None,
                    )
                    self._send_json(200, result)
                    return

                if path == "/gallery/remove":
                    ref_id = str(body.get("id") or body.get("ref_id") or "").strip()
                    result = engine.remove_reference(ref_id)
                    self._send_json(200, result)
                    return

                self._send_json(404, {"error": f"Not found: {path}"})
            except OverflowError as exc:
                self._send_json(413, {"error": str(exc)})
            except KeyError as exc:
                self._send_json(404, {"error": str(exc)})
            except (ServiceInputError, ValueError, TypeError) as exc:
                self._send_json(400, {"error": str(exc)})
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})

    return PatchNetVLADHandler


def serve(hosts: list[str], port: int, engine: Any) -> None:
    handler_cls = make_handler(engine)
    servers: list[ThreadingHTTPServer] = []
    threads: list[threading.Thread] = []
    seen: set[str] = set()

    for host in hosts:
        host = host.strip()
        if not host or host in seen:
            continue
        seen.add(host)
        srv = ThreadingHTTPServer((host, port), handler_cls)
        srv.daemon_threads = True
        servers.append(srv)

    if not servers:
        raise ValueError("No valid bind host provided")

    stop_event = threading.Event()

    def _handle_signal(signum, _frame):
        sys.stdout.write(f"[patch-netvlad] Received signal {signum}, shutting down...\n")
        sys.stdout.flush()
        stop_event.set()
        for s in servers:
            threading.Thread(target=s.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    for srv in servers:
        t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True)
        t.start()
        threads.append(t)
        sys.stdout.write(f"[patch-netvlad] Listening on http://{srv.server_address[0]}:{srv.server_address[1]}\n")
    sys.stdout.flush()

    try:
        while not stop_event.is_set():
            stop_event.wait(0.5)
    finally:
        for s in servers:
            s.server_close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=os.environ.get("PATCH_NETVLAD_BIND_HOST", "127.0.0.1,172.17.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PATCH_NETVLAD_BIND_PORT", "3131")))
    parser.add_argument("--preload", action="store_true", help="Load model and gallery before serving")
    parser.add_argument("--cuda", action="store_true", help="Enable CUDA if available")
    args = parser.parse_args()

    engine = PatchNetVLADEngine(use_cuda=args.cuda)
    if args.preload:
        engine.ensure_loaded()
    hosts = [h.strip() for h in args.host.split(",") if h.strip()]
    serve(hosts, args.port, engine)


if __name__ == "__main__":
    main()
