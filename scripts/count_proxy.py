"""Tiny counting reverse proxy in front of MinIO.

Used by ``demo.verify_cache`` to prove how many S3 requests a cleanup round
actually sends.  Requests are grouped by ``METHOD path?query-key`` (query
*values* are ignored so version IDs do not explode the counters).

    python -m scripts.count_proxy --listen 9002 --upstream http://127.0.0.1:9000

Control endpoints (never forwarded upstream):

* ``GET  /__stats``  → ``{"total": n, "by_action": {...}}``
* ``POST /__reset``  → clear the counters

This is a test aid only; it is not part of the cleanup service.
"""
from __future__ import annotations

import argparse
import http.client
import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict

_COUNTERS: Dict[str, int] = {}
_LOCK = threading.Lock()


def _action(method: str, raw_path: str) -> str:
    parts = urllib.parse.urlsplit(raw_path)
    query_keys = sorted(urllib.parse.parse_qs(parts.query, keep_blank_values=True))
    suffix = "&".join(f"{k}=" for k in query_keys)
    return f"{method} {parts.path}" + (f"?{suffix}" if suffix else "")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    upstream_host = "127.0.0.1"
    upstream_port = 9000

    def log_message(self, fmt, *args):  # keep the demo output clean
        pass

    def _write_json(self, status: int, payload) -> None:
        body = json.dumps(payload, indent=2).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle(self) -> None:
        if self.path == "/__stats":
            with _LOCK:
                total = sum(_COUNTERS.values())
                by_action = dict(sorted(_COUNTERS.items()))
            self._write_json(200, {"total": total, "by_action": by_action})
            return
        if self.path == "/__reset":
            with _LOCK:
                _COUNTERS.clear()
            self._write_json(200, {"reset": True})
            return

        action = _action(self.command, self.path)
        with _LOCK:
            _COUNTERS[action] = _COUNTERS.get(action, 0) + 1

        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else None

        conn = http.client.HTTPConnection(self.upstream_host, self.upstream_port, timeout=60)
        # Keep the original Host header: SigV4 signs it, so rewriting it would
        # make MinIO reject the request with SignatureDoesNotMatch.
        conn.request(self.command, self.path, body=body, headers=dict(self.headers.items()))
        resp = conn.getresponse()
        data = resp.read()

        self.send_response(resp.status)
        for key, value in resp.getheaders():
            if key.lower() in ("transfer-encoding", "connection", "content-length"):
                continue
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)
        conn.close()

    do_GET = _handle
    do_PUT = _handle
    do_POST = _handle
    do_DELETE = _handle
    do_HEAD = _handle


def serve(listen_port: int, upstream: str) -> None:
    parsed = urllib.parse.urlsplit(upstream)
    Handler.upstream_host = parsed.hostname or "127.0.0.1"
    Handler.upstream_port = parsed.port or 9000
    server = ThreadingHTTPServer(("127.0.0.1", listen_port), Handler)
    print(f"count proxy http://127.0.0.1:{listen_port} -> {upstream}")
    server.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", type=int, default=9002)
    parser.add_argument("--upstream", default="http://127.0.0.1:9000")
    args = parser.parse_args()
    serve(args.listen, args.upstream)


if __name__ == "__main__":
    main()
