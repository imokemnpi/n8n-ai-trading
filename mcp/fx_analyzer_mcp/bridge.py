"""File bridge shared by the collector service and MCP refresh tools."""

import json
import os
import sqlite3
import tempfile
import tomllib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .deltas import EventStore, MissingBase, decode_event, now_utc, safe_key
from .analysis_store import AnalysisStore
from .storage import MAX_BYTES, SnapshotConflict, ValidationError

PROJECT = Path(__file__).resolve().parents[2]


@dataclass
class Config:
    bridge_root: Path
    database: Path
    hourly_enabled: bool = False
    targets: list[dict] = field(default_factory=list)
    model: str = ""
    analysis_command: list[str] = field(default_factory=list)
    model_timeout_seconds: int = 180
    max_runs_per_day: int = 24
    max_tick_age_seconds: int = 300
    bars_per_timeframe: int = 50
    knowledge_root: Path | None = None
    chart_legend_path: Path | None = None
    review_output_dir: Path | None = None
    analysis_db: Path | None = None

    @property
    def analysis_database(self) -> Path:
        path = self.analysis_db if self.analysis_db is not None else self.database.with_name(
            self.database.stem + "-analysis.sqlite3")
        if path.resolve() == self.database.resolve() or (
            path.exists() and self.database.exists() and path.samefile(self.database)
        ):
            raise ValueError("chart and analysis databases must use different files")
        return path

    @property
    def hourly_active(self) -> bool:
        try:
            override = (self.bridge_root / "hourly-analysis.txt").read_text(encoding="ascii").strip()
        except (OSError, UnicodeError):
            return self.hourly_enabled
        return {"on": True, "off": False}.get(override, self.hourly_enabled)

    @property
    def analysis_ready(self) -> bool:
        return bool(self.model and self.analysis_command and self.targets)


def load_config() -> Config:
    filename = os.environ.get("FX_ANALYZER_CONFIG")
    data = {}
    base = PROJECT
    if filename:
        path = Path(filename).resolve()
        data = tomllib.loads(path.read_text(encoding="utf-8-sig"))
        base = path.parent
    default_bridge = (Path(os.environ["APPDATA"]) / "MetaQuotes/Terminal/Common/Files/FxAnalyzer") if "APPDATA" in os.environ else PROJECT / "data/bridge"
    def configured_path(key, default):
        value = os.environ.get("FX_ANALYZER_" + key.upper()) or data.get(key) or default
        result = Path(value).expanduser()
        return (base / result).resolve() if not result.is_absolute() else result.resolve()
    analysis = data.get("analysis", {})
    cfg = Config(
        bridge_root=configured_path("bridge_root", default_bridge),
        database=configured_path("v2_db", PROJECT / "data/fx-analyzer-v2.sqlite3"),
        knowledge_root=configured_path("knowledge_root", data.get("knowledge_root")) if data.get("knowledge_root") or os.environ.get("FX_ANALYZER_KNOWLEDGE_ROOT") else None,
        hourly_enabled=analysis.get("enabled", False), targets=data.get("targets", []),
        chart_legend_path=base / 'chart-legend.md',
        review_output_dir=configured_path('review_output_dir', Path.home() / 'Downloads'),
        analysis_db=configured_path("analysis_db", None) if data.get("analysis_db") or os.environ.get("FX_ANALYZER_ANALYSIS_DB") else None,
        model=analysis.get("model", ""), analysis_command=analysis.get("command", []),
        model_timeout_seconds=analysis.get("timeout_seconds", 180), max_runs_per_day=analysis.get("max_runs_per_day", 24),
        max_tick_age_seconds=analysis.get("max_tick_age_seconds", 300), bars_per_timeframe=analysis.get("bars_per_timeframe", 50),
    )
    if type(cfg.hourly_enabled) is not bool or not isinstance(cfg.model, str) or not isinstance(cfg.analysis_command, list) or not all(isinstance(s, str) and s for s in cfg.analysis_command):
        raise ValidationError("invalid analysis configuration")
    for value, low, high in ((cfg.model_timeout_seconds, 1, 600), (cfg.max_runs_per_day, 1, 1000), (cfg.max_tick_age_seconds, 1, 3600), (cfg.bars_per_timeframe, 1, 200)):
        if type(value) is not int or not low <= value <= high:
            raise ValidationError("analysis configuration outside allowed range")
    if not isinstance(cfg.targets, list):
        raise ValidationError("targets must be an array")
    seen = set()
    for target in cfg.targets:
        if not isinstance(target, dict) or set(target) != {"source_id", "chart_id", "symbol"}:
            raise ValidationError("each target requires source_id, chart_id and symbol")
        safe_key(target["source_id"])
        safe_key(target["chart_id"])
        if not isinstance(target["symbol"], str) or not target["symbol"].strip():
            raise ValidationError("invalid target symbol")
        identity = (target["source_id"], target["chart_id"])
        if identity in seen:
            raise ValidationError("duplicate analysis source/chart")
        seen.add(identity)
    return cfg


def atomic_write(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temp = tempfile.mkstemp(prefix=".writing-", suffix=".part", dir=path.parent)
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


class FileBridge:
    def __init__(self, config: Config):
        self.config = config
        self.store = EventStore(config.database)
        self.analysis_store = AnalysisStore(config.analysis_database)
        self.scan_cursor = ""
        self.batch_limit = 500

    def chart_folder(self, source: str, chart: str) -> Path:
        return self.config.bridge_root / safe_key(source) / safe_key(chart)

    def refresh(self, source: str, chart: str, symbol: str, mode: str = "delta") -> dict:
        request = self.store.create_request(source, chart, symbol, mode)
        self.publish_request(request)
        return request

    def publish_request(self, request: dict) -> None:
        expiry = int(datetime.fromisoformat(request["expires_at"]).timestamp())
        issued = int(datetime.fromisoformat(request["issued_at"]).timestamp())
        # Three ASCII lines, intentionally trivial for MQL4 to parse.
        body = f"{expiry}\n{request['mode']}\n{issued}\n".encode("ascii")
        path = self.chart_folder(request["source_id"], request["chart_id"]) / "requests" / (safe_key(request["id"]) + ".req")
        atomic_write(path, body)

    def recover_requests(self) -> bool:
        pending = False
        with self.store.connection() as conn:
            rows = conn.execute("SELECT * FROM refresh_requests WHERE status='pending'").fetchall()
            for row in rows:
                request = dict(row)
                path = self.chart_folder(row["source_id"], row["chart_id"]) / "requests" / (row["id"] + ".req")
                if row["expires_at"] < now_utc():
                    conn.execute("UPDATE refresh_requests SET status='timeout' WHERE id=?", (row["id"],))
                    path.unlink(missing_ok=True)
                else:
                    pending = True
                    if not path.exists():
                        self.publish_request(request)
        return pending

    def collect_once(self) -> dict:
        counts = {"applied": 0, "duplicate": 0, "superseded": 0, "waiting": 0, "rejected": 0}
        if not self.config.bridge_root.exists():
            return counts
        paths = sorted(self.config.bridge_root.glob("*/*/outbox/*.json"))
        pending = [p for p in paths if not (p.parent.parent / "receipts" / (p.stem + ".ack")).exists()]
        # Rotate work so a large set of missing-predecessor events cannot starve
        # the later baseline that is needed to recover them.
        after = [p for p in pending if str(p) > self.scan_cursor]
        before = [p for p in pending if str(p) <= self.scan_cursor]
        for path in (after + before)[:self.batch_limit]:
            self.scan_cursor = str(path)
            if path.is_symlink() or any(parent.is_symlink() for parent in path.parents if parent != self.config.bridge_root.parent):
                continue
            folder = path.parent.parent
            try:
                source, chart = safe_key(folder.parent.name), safe_key(folder.name)
                safe_key(path.stem) # Numeric filenames also satisfy the safe-key contract.
                with path.open("rb") as stream:
                    event = decode_event(stream.read(MAX_BYTES + 1))
                if event["source_id"] != source or event["chart_id"] != chart:
                    raise ValidationError("event source/chart differs from its folder")
                if path.stem != f"{event['event_sequence']:020}":
                    raise ValidationError("filename must match the 20-digit event_sequence")
                receipt = folder / "receipts" / (path.stem + ".ack")
                # Acknowledged files are retained until the EA removes them.
                # Replaying is safe and recreates a lost receipt after a crash.
                result = self.store.apply(event)
                counts["duplicate" if not result["inserted"] else result["disposition"]] += 1
                atomic_write(receipt, b"ok\n")
                for rid in event["request_ids"]:
                    request = self.store.request(rid)
                    if request["status"] == "complete":
                        (folder / "requests" / (rid + ".req")).unlink(missing_ok=True)
            except MissingBase:
                counts["waiting"] += 1
                self._request_baseline(source, chart, event["symbol"])
            except (ValidationError, SnapshotConflict) as exc:
                counts["rejected"] += 1
                rejected = folder / "rejected"
                rejected.mkdir(parents=True, exist_ok=True)
                # Preserve bytes and expose only a validation message, never raw descriptions.
                destination = rejected / path.name
                if destination.exists():
                    destination = rejected / (path.stem + "-" + str(time_ns()) + ".json")
                os.replace(path, destination)
                atomic_write(destination.with_suffix(".error.txt"), str(exc).encode("utf-8"))
            except (OSError, sqlite3.Error):
                counts["waiting"] += 1 # Leave file in place; never ack an uncommitted write.
        return counts

    def _request_baseline(self, source: str, chart: str, symbol: str) -> None:
        with self.store.connection() as conn:
            row = conn.execute("SELECT 1 FROM refresh_requests WHERE source_id=? AND chart_id=? AND symbol=? AND mode='baseline' AND status='pending' AND expires_at>=?", (source, chart, symbol, now_utc())).fetchone()
        if not row:
            self.refresh(source, chart, symbol, "baseline")

    def refresh_status(self, rid: str) -> dict:
        result = self.store.request(rid)
        if result["status"] == "complete":
            result["context"] = self.store.context(result["source_id"], result["chart_id"], result["symbol"], self.config.bars_per_timeframe, event_pk=result["completed_event"])
        return result


def time_ns() -> int:
    import time
    return time.time_ns()
