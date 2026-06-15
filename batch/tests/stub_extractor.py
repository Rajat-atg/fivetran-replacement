"""
stub_extractor.py — Minimal HTTP stub for the small-table extractor Cloud Function.

Used only in local Docker Compose testing (batch/tests/docker-compose.test.yml).
Accepts POST /extract and returns the JSON shape that call_small_extractor_cf expects:

    {"status": "ok", "rows_extracted": <int>, "bytes_written": <int>}

Any other path returns 404.  No authentication, no real extraction logic.
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class StubHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:  # suppress default request log noise
        print(f"stub_extractor: {fmt % args}", flush=True)

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/extract":
            self._send_json(404, {"error": f"unknown path: {self.path}"})
            return

        # Read (and discard) the request body so the connection stays clean.
        length = int(self.headers.get("Content-Length", 0))
        body_raw = self.rfile.read(length) if length else b""
        try:
            body = json.loads(body_raw) if body_raw else {}
        except json.JSONDecodeError:
            body = {}

        table_config_id = body.get("table_config_id", "unknown")
        print(f"stub_extractor: received extract request for table_config_id={table_config_id}", flush=True)

        self._send_json(200, {
            "status": "ok",
            "rows_extracted": 42,
            "bytes_written": 4096,
            "table_config_id": table_config_id,
        })

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            self._send_json(200, {"status": "ok"})
        else:
            self._send_json(404, {"error": "not found"})


if __name__ == "__main__":
    port = 8090
    server = HTTPServer(("0.0.0.0", port), StubHandler)
    print(f"stub_extractor: listening on port {port}", flush=True)
    server.serve_forever()
