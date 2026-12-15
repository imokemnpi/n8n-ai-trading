"""Serve the private workflow endpoints without a periodic collection worker."""
import http.client
import json
import os
import re
import sqlite3
import subprocess
from http.server import ThreadingHTTPServer
from threading import Lock
from pathlib import Path

from fx_analyzer_mcp.bridge import atomic_write, load_config
from fx_analyzer_mcp.deltas import now_utc
from fx_analyzer_mcp.market_alerts import record_alerts
from market_data import MarketDataHandler
from workflow_review import export_workflow_review
from workflow_forecast import publish_directions
from workflow_memory import prepare as prepare_memory, save as save_memory
from workflow_runs import REVIEW_LOCK, REVIEW_TEMPLATE, RunError, create_run, run_review, run_step
import workflow_experience as experience
import workflow_account as account

COLLECTION_LOCK = Lock()
EXPERIENCE_ROUTES = {"/experience/user-arrows/import", "/experience/evaluate", "/experience/review", "/experience/summary"}
RUN_STEP = re.compile(r"/runs/(run-[0-9A-Za-z-]+)/([a-z]+)")
CODEX_ROUTES = {"/candidates", "/judge", "/decisions", "/reviews"}
MAX_BODY = 1024 * 1024
MAX_ANALYSIS_BODY = 8 * MAX_BODY


class WorkflowHandler(MarketDataHandler):
    def do_GET(self):
        if self.path == "/healthz":
            self.forward_to_codex()
        elif re.fullmatch(r"/review-html/FX-Review-\d{4}-\d{4}-\d{4}\.HTML", self.path):
            self.download_review(self.path.rsplit("/", 1)[-1])
        else:
            super().do_GET()

    def download_review(self, filename):
        try:
            content = (load_config().review_output_dir / filename).read_bytes()
        except FileNotFoundError:
            self.send_json(404, {"error": "review_not_found"})
        except OSError:
            self.send_json(503, {"error": "html_review_unavailable"})
        else:
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

    def do_POST(self):
        if self.path == "/collect":
            self.collect_once()
        elif self.path == "/market-alerts":
            self.record_market_alerts()
        elif self.path == "/review-html":
            self.render_review()
        elif self.path in ("/forecast-memory/read", "/forecast-memory/save"):
            self.forecast_memory()
        elif self.path == "/runs" or RUN_STEP.fullmatch(self.path):
            self.handle_run()
        elif self.path in EXPERIENCE_ROUTES:
            self.handle_experience()
        elif self.path in ("/account/track", "/account/summary"):
            self.handle_account()
        elif self.path == "/account/practice":
            self.record_practice()
        elif self.path in CODEX_ROUTES:
            self.forward_to_codex()
        else:
            self.send_json(404, {"error": "not_found"})

    def handle_account(self):
        """POST /account/track (every 5 minutes) | /account/summary (virtual account results in R)."""
        size = int(self.headers.get("Content-Length", "0") or 0)
        if size:
            self.rfile.read(min(size, MAX_BODY))
        try:
            result = account.track() if self.path == "/account/track" else account.summary()
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
            self.log_error("Account step failed: %s %s", self.path, type(error).__name__)
            self.send_json(503, {"error": "account_unavailable"})
        else:
            self.send_json(200, result)

    def record_practice(self):
        """POST /account/practice: one finished trade from the Main-PC practice EA (relayed by /ea/practice)."""
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= MAX_BODY:
                raise ValueError("invalid size")
            trade = json.loads(self.rfile.read(size))
        except ValueError:
            self.send_json(400, {"error": "invalid_practice_trade"})
            return
        try:
            result = account.record_practice(trade)
        except ValueError as error:
            self.send_json(400, {"error": "invalid_practice_trade", "detail": str(error)[:80]})
        except (OSError, sqlite3.Error) as error:
            self.log_error("Practice record failed: %s", type(error).__name__)
            self.send_json(503, {"error": "account_unavailable"})
        else:
            self.send_json(200, result)

    def handle_experience(self):
        """POST /experience/user-arrows/import | /experience/evaluate | /experience/review | /experience/summary."""
        size = int(self.headers.get("Content-Length", "0") or 0)
        if size:
            self.rfile.read(min(size, MAX_BODY))
        try:
            if self.path == "/experience/user-arrows/import":
                result = experience.import_user_arrows()
            elif self.path == "/experience/evaluate":
                result = experience.evaluate_records()
            elif self.path == "/experience/review":
                result = run_review()
            else:
                result = {"markdown": experience.summary_markdown()}
        except RunError as error:
            self.log_error("Experience step failed: %s %s", self.path, error.error)
            self.send_json(error.status, error.body())
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
            self.log_error("Experience step failed: %s %s", self.path, type(error).__name__)
            self.send_json(503, {"error": "experience_unavailable"})
        else:
            self.send_json(200, result)

    def handle_run(self):
        """Six-hour analysis by run id: POST /runs, then /runs/<id>/candidates|judge|decision|html."""
        size = int(self.headers.get("Content-Length", "0") or 0)
        if size:
            self.rfile.read(min(size, MAX_BODY))
        match = RUN_STEP.fullmatch(self.path)
        try:
            if match:
                result = run_step(match[1], match[2])
            else:
                result = create_run()
        except RunError as error:
            if error.status >= 500:
                self.log_error("Run step failed: %s %s", self.path, error.error)
            self.send_json(error.status, error.body())
        except (OSError, ValueError, sqlite3.Error) as error:
            self.log_error("Run step failed: %s %s", self.path, type(error).__name__)
            self.send_json(503, {"error": "run_unavailable"})
        else:
            self.send_json(201 if not match else 200, result)

    def render_review(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= MAX_ANALYSIS_BODY:
                raise ValueError("Invalid review request size")
            payload = json.loads(self.rfile.read(size))
            with REVIEW_LOCK:
                result = export_workflow_review(load_config().review_output_dir, REVIEW_TEMPLATE, payload)
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            self.log_error("Invalid HTML review: %s", type(error).__name__)
            self.send_json(400, {"error": "invalid_html_review"})
        except OSError as error:
            self.log_error("HTML review unavailable: %s", type(error).__name__)
            self.send_json(503, {"error": "html_review_unavailable"})
        else:
            self.send_json(200, result)

    def record_market_alerts(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= MAX_BODY:
                raise ValueError("Invalid notification request size")
            payload = json.loads(self.rfile.read(size))
            if not isinstance(payload, dict):
                raise ValueError("Invalid notification request")
            database = load_config().database.parent / "fx-market-alerts.sqlite3"
            counts = record_alerts(database, payload.get("marketContext"))
        except (AttributeError, TypeError, ValueError, OverflowError):
            self.send_json(400, {"error": "invalid_market_context"})
        except (OSError, sqlite3.Error) as error:
            self.log_error("Market alert recording failed: %s", type(error).__name__)
            self.send_json(503, {"error": "market_alert_store_unavailable"})
        else:
            self.send_json(200, {"status": "ok", **counts})

    def collect_once(self):
        if not COLLECTION_LOCK.acquire(blocking=False):
            self.send_json(409, {"error": "collection_already_running"})
            return
        try:
            completed = subprocess.run(
                ["fx-analyzer-service", "--once", "--config", os.environ["FX_ANALYZER_CONFIG"]],
                capture_output=True, check=True, text=True, timeout=70,
            )
            counts = json.loads(completed.stdout)
            collected_at = now_utc()
            status = {"status": "on_demand", "updated_at": collected_at, "collection": counts}
            atomic_write(load_config().bridge_root / "service-status.json", json.dumps(status).encode())
            self.send_json(200, {"status": "ok", "collected_at": collected_at, "collection": counts})
        except subprocess.TimeoutExpired:
            self.send_json(504, {"error": "collection_timed_out"})
        except (OSError, ValueError, subprocess.CalledProcessError) as error:
            self.log_error("On-demand collection failed: %s", type(error).__name__)
            self.send_json(503, {"error": "collection_failed"})
        finally:
            COLLECTION_LOCK.release()

    def forecast_memory(self):
        reading = self.path == "/forecast-memory/read"
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= MAX_ANALYSIS_BODY:
                raise ValueError("Invalid request size")
            request = json.loads(self.rfile.read(size))
            context = request["marketContext"]
            if not isinstance(context, dict) or not isinstance(context.get("charts"), list):
                raise ValueError("Invalid market context")
            if reading:
                result = {"marketContext": context}
            else:
                result = request["verdict"]
                if not isinstance(result, dict) or not isinstance(request.get("slot"), str):
                    raise ValueError("Invalid verdict")
        except (ValueError, KeyError, TypeError):
            self.send_json(400, {"error": "invalid_forecast_memory_request"})
            return

        try:
            memory_db = load_config().database.parent / "forecast-memory.sqlite3"
            if reading:
                context["forecastMemory"] = prepare_memory(memory_db, request)
            else:
                save_memory(memory_db, request, result)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
            self.log_error("Forecast memory operation failed: %s", type(error).__name__)
            if reading:
                context["forecastMemory"] = {}
            result["memory_status"] = "failed"
        else:
            result["memory_status"] = "read" if reading else "saved"
        self.send_json(200, result)

    def forward_to_codex(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            limit = MAX_ANALYSIS_BODY if self.path in ("/candidates", "/judge") else MAX_BODY
            if not 0 <= size <= limit:
                raise ValueError
        except ValueError:
            self.send_json(400, {"error": "invalid_body_size"})
            return
        body = self.rfile.read(size) if size else None
        memory_db = None
        if self.path in ("/candidates", "/judge") and body:
            try:
                request = json.loads(body)
                if (isinstance(request, dict) and isinstance(request.get("marketContext"), dict)
                        and request.get("memory_managed_by_workflow") is not True):
                    memory_db = load_config().database.parent / "forecast-memory.sqlite3"
                    request["marketContext"]["forecastMemory"] = prepare_memory(memory_db, request)
                    body = json.dumps(request).encode("utf-8")
            except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
                self.log_error("Forecast memory read failed: %s", type(error).__name__)
        conn = http.client.HTTPConnection("127.0.0.1", 8081, timeout=365)
        try:
            conn.request(self.command, self.path, body=body,
                         headers={"Content-Type": "application/json"})
            reply = conn.getresponse()
            status = reply.status
            result = json.loads(reply.read())
        except (OSError, ValueError, http.client.HTTPException):
            self.send_json(502, {"error": "codex_runner_unavailable"})
            return
        finally:
            conn.close()
        if self.path == "/judge" and status == 200:
            try:
                result["forecast_written"] = publish_directions(load_config(), json.loads(body), result)
                if memory_db is not None:
                    try:
                        save_memory(memory_db, json.loads(body), result)
                    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
                        self.log_error("Forecast memory write failed: %s", type(error).__name__)
            except (OSError, KeyError, TypeError, ValueError) as error:
                self.log_error("Forecast publication failed: %s", type(error).__name__)
                self.send_json(503, {"error": "forecast_publication_failed"})
                return
        self.send_json(status, result)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), WorkflowHandler).serve_forever()
