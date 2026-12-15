"""Local HTTP ingestion or explicit JSON file import; standard library only."""

import argparse
import hmac
import json
import os
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from .storage import MAX_BYTES, SnapshotConflict, SnapshotStore, ValidationError, decode_snapshot


def make_server(store: SnapshotStore, token: str, port: int = 8765) -> ThreadingHTTPServer:
    if len(token) < 32 or not token.isascii() or any(char.isspace() for char in token):
        raise ValueError("FX_INGEST_TOKEN must be at least 32 non-whitespace ASCII characters")

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(10)

        def log_message(self, format, *args):
            # No request headers, secrets or object descriptions in access logs.
            return

        def reply(self, status: int, body: dict):
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_POST(self):
            if self.path != "/v1/snapshots":
                self.reply(404, {"error": "not found"})
                return
            supplied = self.headers.get("Authorization", "")
            if not hmac.compare_digest(supplied.encode("utf-8"), f"Bearer {token}".encode("ascii")):
                self.reply(401, {"error": "unauthorized"})
                return
            if self.headers.get_content_type() != "application/json":
                self.reply(415, {"error": "Content-Type must be application/json"})
                return
            if self.headers.get("Transfer-Encoding"):
                self.reply(400, {"error": "chunked requests are not supported"})
                return
            try:
                lengths = self.headers.get_all("Content-Length", [])
                if len(lengths) != 1:
                    raise ValueError()
                length = int(lengths[0])
                if length <= 0:
                    raise ValueError()
            except ValueError:
                self.reply(400, {"error": "one positive Content-Length is required"})
                return
            if length > MAX_BYTES:
                self.reply(413, {"error": "snapshot exceeds 2 MiB"})
                return
            try:
                raw = self.rfile.read(length)
                if len(raw) != length:
                    raise ValidationError("incomplete request body")
                result = store.save(decode_snapshot(raw))
            except SnapshotConflict as exc:
                self.reply(409, {"error": str(exc)})
            except ValidationError as exc:
                self.reply(400, {"error": str(exc)})
            except (TimeoutError, ConnectionError):
                self.reply(408, {"error": "incomplete request body"})
            except (sqlite3.Error, OSError):
                self.reply(503, {"error": "local storage unavailable; retry the same event_id"})
            else:
                self.reply(201 if result["inserted"] else 200, result)

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, help="SQLite path; otherwise FX_ANALYZER_DB or project data folder")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--port", type=int, default=8765)
    load = commands.add_parser("import")
    load.add_argument("file", type=Path)
    args = parser.parse_args()
    store = SnapshotStore(args.db)
    if args.command == "import":
        try:
            with args.file.open("rb") as stream:
                result = store.save(decode_snapshot(stream.read(MAX_BYTES + 1)))
        except (ValidationError, SnapshotConflict, OSError, sqlite3.Error) as exc:
            parser.exit(1, f"Import failed: {exc}\n")
        print(json.dumps(result))
    else:
        try:
            server = make_server(store, os.environ.get("FX_INGEST_TOKEN", ""), args.port)
        except (ValueError, OSError) as exc:
            parser.exit(1, f"Startup failed: {exc}\n")
        print(f"Receiver: http://127.0.0.1:{server.server_port}/v1/snapshots", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()


if __name__ == "__main__":
    main()
