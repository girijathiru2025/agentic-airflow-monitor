"""Stand-in for a supplier's price API with brief outages (demo only).

The first request with a given X-Request-Id gets a 503; later ones succeed.
supplier_price_sync sends its DAG run ID, so every new run fails once and
then works when the task is retried. Seen IDs are kept in memory, so
restarting this service resets them.
"""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PRICES = [{"sku": "A-100", "price": 12.5}, {"sku": "B-200", "price": 48.0}]


class Handler(BaseHTTPRequestHandler):
    seen: set[str] = set()

    def do_GET(self) -> None:
        request_id = self.headers.get("X-Request-Id", "")
        if request_id in self.seen:
            self._reply(200, PRICES)
        else:
            self.seen.add(request_id)
            self._reply(503, {"error": "service temporarily unavailable"})

    def _reply(self, status: int, body) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
