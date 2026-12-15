"""Run the file collector and optional hourly analysis; no HTTP server required."""

import argparse
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from queue import Empty

from .analysis import FORECAST_HOLD, HourlyAnalysis, analysis_slot
from .bridge import FileBridge, atomic_write, load_config
from .deltas import canonical, now_utc
from .collection_endpoint import collection_endpoint
from .storage import MAX_BYTES, SnapshotStore, database_path, decode_snapshot


COLLECTION_INTERVAL_SECONDS = 10 * 60
REFRESH_CHECK_SECONDS = 10
MAINTENANCE_INTERVAL_SECONDS = 60
ANALYSIS_IDLE_CHECK_SECONDS = 60
ANALYSIS_ACTIVE_CHECK_SECONDS = 1


@contextmanager
def singleton(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as handle:
        handle.seek(0)
        if os.name == "nt":
            import msvcrt
            if path.stat().st_size == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            if os.name == "nt":
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


class ChartActivity:
    def __init__(self, root):
        self.root = root
        self.revisions = {}
        self.seen_arrows = set()

    def poll(self):
        for receipt in sorted(self.root.glob("*/*/drawings/applied.txt")):
            revision = receipt.read_text(encoding="ascii").strip()
            if revision and self.revisions.get(receipt) != revision:
                self.revisions[receipt] = revision
                print(f"[FX] {now_utc()} mirror {receipt.parents[1].name}", flush=True)
        current = set(self.root.glob("*/*/ai-arrows/*.drawn"))
        for receipt in sorted(current - self.seen_arrows):
            print(f"[FX] {now_utc()} arrow {receipt.parents[1].name}", flush=True)
        self.seen_arrows = current


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="collect files once; no model calls")
    parser.add_argument("--config", type=Path, help="configuration file")
    parser.add_argument("--import-v1-outbox", type=Path, help="archive legacy v1 JSON files without deleting originals")
    parser.add_argument("--legacy-db", type=Path, default=None)
    args = parser.parse_args()
    if args.config:
        os.environ["FX_ANALYZER_CONFIG"] = str(args.config.resolve())
    if args.import_v1_outbox:
        if not args.import_v1_outbox.is_dir():
            parser.exit(1, "Legacy outbox directory does not exist.\n")
        store = SnapshotStore(args.legacy_db or database_path())
        count = 0
        for path in sorted(args.import_v1_outbox.glob("*.json")):
            with path.open("rb") as stream:
                store.save(decode_snapshot(stream.read(MAX_BYTES + 1)))
            count += 1
        print(json.dumps({"archived": count, "original_files_preserved": True}))
        return
    config = load_config()
    bridge = FileBridge(config)
    try:
        with singleton(config.bridge_root / "service.lock"), collection_endpoint(
            None if args.once else os.environ.get("FX_COLLECT_HTTP_PORT")
        ) as pending:
            if args.once:
                bridge.recover_requests()
                print(json.dumps(bridge.collect_once()))
                return
            hourly = HourlyAnalysis(bridge)
            next_collection = next_refresh = next_analysis = next_maintenance = time.monotonic()
            counts = {}
            activity = ChartActivity(config.bridge_root)
            print("FX Analyzer file service started", flush=True)
            try:
                while True:
                    try:
                        now = time.monotonic()
                        refresh_pending = False
                        if now >= next_refresh:
                            next_refresh = now + REFRESH_CHECK_SECONDS
                            refresh_pending = bridge.recover_requests()
                        try:
                            request = pending.get_nowait()
                        except Empty:
                            request = None
                        if request is not None and not request.set_running_or_notify_cancel():
                            request = None
                        if request is not None or refresh_pending or now >= next_collection:
                            if now >= next_collection:
                                next_collection = now + COLLECTION_INTERVAL_SECONDS
                            try:
                                counts = bridge.collect_once()
                            except Exception as error:
                                if request is not None:
                                    request.set_exception(error)
                                raise
                            if request is not None:
                                request.set_result({"status": "ok", "collected_at": now_utc(), "collection": counts})
                            if counts['applied']:
                                print(f"[FX] {now_utc()} capture {counts['applied']}", flush=True)
                        if now >= next_analysis:
                            next_analysis = now + ANALYSIS_ACTIVE_CHECK_SECONDS
                            wall_now = datetime.now(timezone.utc)
                            slot_end = datetime.fromisoformat(analysis_slot(wall_now)) + FORECAST_HOLD
                            interval = ANALYSIS_ACTIVE_CHECK_SECONDS if hourly.tick(wall_now) else ANALYSIS_IDLE_CHECK_SECONDS
                            next_analysis = now + min(interval, (slot_end - wall_now).total_seconds())
                        if now >= next_maintenance:
                            next_maintenance = now + MAINTENANCE_INTERVAL_SECONDS
                            atomic_write(config.bridge_root / "service-status.json", canonical({
                                "updated_at": now_utc(), "status": "running", "collection": counts,
                                "hourly_analysis": hourly.configuration_status(),
                            }).encode("utf-8"))
                            activity.poll()
                            hourly.publish_reviews(datetime.now(timezone.utc))
                    except (OSError, ValueError, sqlite3.Error) as exc:
                        print("Service cycle failed: " + type(exc).__name__, flush=True)
                    deadline = min(next_collection, next_refresh, next_analysis, next_maintenance)
                    time.sleep(max(0, deadline - time.monotonic()))
            except KeyboardInterrupt:
                pass
            finally:
                hourly.close()
    except OSError:
        parser.exit(1, "Service lock or file access unavailable; check whether another service is running.\n")


if __name__ == "__main__":
    main()
