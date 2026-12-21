"""Stdlib HTTP server shell over BrokerAPI (no third-party deps)."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .api import BrokerAPI


def make_handler(api):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _handle(self, method):
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            body = None
            if raw:
                try:
                    body = json.loads(raw.decode("utf-8"))
                except ValueError:
                    return self._send(400, {"error": "validation_error",
                                            "message": "body is not valid JSON"})
            headers = {k.lower(): v for k, v in self.headers.items()}
            status, payload = api.handle(method, self.path, body, headers)
            self._send(status, payload)

        def _send(self, status, payload):
            data = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if status != 204:
                self.wfile.write(data)

        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

        def do_DELETE(self):
            self._handle("DELETE")

        def log_message(self, *args):  # keep test/CLI output clean
            pass

    return Handler


def serve(broker, host="127.0.0.1", port=8765, token_manager=None):
    api = BrokerAPI(broker, token_manager=token_manager)
    server = ThreadingHTTPServer((host, port), make_handler(api))
    print(f"message-queue API listening on http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return server
