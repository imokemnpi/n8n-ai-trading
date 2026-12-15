"""Allow a private n8n workflow to request a pass from the running collector."""
import json
from concurrent.futures import Future, TimeoutError
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Full, Queue
from threading import Thread


@contextmanager
def collection_endpoint(port):
    pending = Queue(maxsize=1)
    if not port:
        yield pending
        return

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/collect":
                self.send_json(404, {"error": "not_found"})
                return
            future = Future()
            try:
                pending.put_nowait(future)
            except Full:
                self.send_json(409, {"error": "collection_already_queued"})
                return
            try:
                result = future.result(timeout=70)
            except TimeoutError:
                future.cancel()
                self.send_json(504, {"error": "collection_timed_out"})
            except Exception:
                self.send_json(503, {"error": "collection_failed"})
            else:
                self.send_json(200, result)

        def send_json(self, status, result):
            body = json.dumps(result).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("0.0.0.0", int(port)), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield pending
        finally:
            server.shutdown()
            thread.join()
