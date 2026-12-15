"""Versioned observations, projections and refresh requests for file ingestion."""

import hashlib
import json
import sqlite3
import uuid
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .storage import MAX_BYTES, SnapshotConflict, ValidationError, _unique_keys, fields, text, utc_timestamp, validate_snapshot


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def safe_key(value: str) -> str:
    if not isinstance(value, str) or not 1 <= len(value) <= 40 or not all(c.isascii() and (c.isalnum() or c in "-_") for c in value):
        raise ValidationError("IDs must be 1..40 ASCII letters, digits, hyphens or underscores")
    return value


class MissingBase(ValueError):
    """Do not apply a delta whose predecessor is unavailable."""


def decode_event(raw: bytes) -> dict:
    if len(raw) > MAX_BYTES:
        raise ValidationError("event exceeds 2 MiB")
    try:
        event = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique_keys)
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise ValidationError("invalid UTF-8 JSON") from exc
    validate_event(event)
    return event


def validate_event(event: dict) -> str:
    fields(event, {
        "schema_version", "source_id", "chart_id", "symbol", "event_id", "event_sequence",
        "stream_id", "previous_event_id", "mode", "captured_at", "chart_timeframe",
        "sma_applied_price", "settings_version", "request_ids", "bars_upsert", "objects_upsert",
        "objects_delete", "observation_status",
    })
    if type(event["schema_version"]) is not int or event["schema_version"] != 2:
        raise ValidationError("expected schema_version 2")
    safe_key(event["source_id"])
    safe_key(event["chart_id"])
    for key in ("event_id", "stream_id", "settings_version"):
        text(event[key], key)
    if type(event["event_sequence"]) is not int or not 1 <= event["event_sequence"] < 9_000_000_000_000_000:
        raise ValidationError("invalid event_sequence")
    if event["mode"] not in ("baseline", "delta"):
        raise ValidationError("invalid mode")
    if event["mode"] == "baseline":
        if event["previous_event_id"] is not None or not event["bars_upsert"]:
            raise ValidationError("baseline requires bars and a null predecessor")
    else:
        text(event["previous_event_id"], "previous_event_id")
    captured = validate_snapshot({
        "schema_version": 1, "source_id": event["source_id"], "chart_id": event["chart_id"],
        "symbol": event["symbol"], "event_id": event["event_id"], "captured_at": event["captured_at"],
        "chart_timeframe": event["chart_timeframe"], "sma_applied_price": event["sma_applied_price"],
        "bars": event["bars_upsert"], "objects": event["objects_upsert"],
    }, allow_empty_bars=True)
    requests = event["request_ids"]
    if not isinstance(requests, list) or len(requests) > 32:
        raise ValidationError("at most 32 request_ids are allowed")
    for request in requests:
        safe_key(request)
    if len(set(requests)) != len(requests):
        raise ValidationError("duplicate request_id")
    deleted = event["objects_delete"]
    if not isinstance(deleted, list) or len(deleted) > 1000:
        raise ValidationError("invalid objects_delete")
    for name in deleted:
        text(name, "deleted object name")
    if len(set(deleted)) != len(deleted) or set(deleted) & {o["name"] for o in event["objects_upsert"]}:
        raise ValidationError("conflicting object operations")
    if event["mode"] == "baseline" and deleted:
        raise ValidationError("baseline objects are a complete set, not explicit deletions")
    status = event["observation_status"]
    fields(status, {"connected", "history_complete", "last_tick_at"})
    if type(status["connected"]) is not bool or type(status["history_complete"]) is not bool:
        raise ValidationError("observation flags must be booleans")
    if status["last_tick_at"] is not None and utc_timestamp(status["last_tick_at"]) > captured:
        raise ValidationError("last_tick_at cannot be after captured_at")
    if len(canonical(event).encode("utf-8")) > MAX_BYTES:
        raise ValidationError("event exceeds 2 MiB")
    return captured


SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
 id INTEGER PRIMARY KEY, source_id TEXT NOT NULL, chart_id TEXT NOT NULL, symbol TEXT NOT NULL,
 event_id TEXT NOT NULL, event_sequence INTEGER NOT NULL, stream_id TEXT NOT NULL,
 captured_at TEXT NOT NULL, received_at TEXT NOT NULL, digest TEXT NOT NULL,
 disposition TEXT NOT NULL, payload TEXT NOT NULL,
 UNIQUE(source_id,event_id), UNIQUE(source_id,chart_id,event_sequence));
CREATE INDEX IF NOT EXISTS events_target ON events(source_id,chart_id,id);
CREATE TABLE IF NOT EXISTS heads (
 source_id TEXT NOT NULL, chart_id TEXT NOT NULL, event_pk INTEGER NOT NULL,
 PRIMARY KEY(source_id,chart_id));
CREATE TABLE IF NOT EXISTS entities (
 source_id TEXT NOT NULL, chart_id TEXT NOT NULL, symbol TEXT NOT NULL, settings TEXT NOT NULL,
 kind TEXT NOT NULL, entity_key TEXT NOT NULL, event_pk INTEGER NOT NULL,
 birth_event INTEGER NOT NULL, payload TEXT,
 PRIMARY KEY(source_id,chart_id,symbol,settings,kind,entity_key));
CREATE TABLE IF NOT EXISTS revisions (
 event_pk INTEGER NOT NULL, source_id TEXT NOT NULL, chart_id TEXT NOT NULL, symbol TEXT NOT NULL,
 settings TEXT NOT NULL, kind TEXT NOT NULL, entity_key TEXT NOT NULL, birth_event INTEGER NOT NULL,
 payload TEXT, PRIMARY KEY(event_pk,kind,entity_key));
CREATE INDEX IF NOT EXISTS revisions_target ON revisions(source_id,chart_id,symbol,settings,event_pk);
CREATE TABLE IF NOT EXISTS refresh_requests (
 id TEXT PRIMARY KEY, source_id TEXT NOT NULL, chart_id TEXT NOT NULL, symbol TEXT NOT NULL,
 issued_at TEXT NOT NULL, expires_at TEXT NOT NULL, mode TEXT NOT NULL,
 status TEXT NOT NULL, completed_event INTEGER, error TEXT);
"""


class EventStore:
    def __init__(self, path: Path | str):
        self.path = Path(path)

    @contextmanager
    def connection(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=10)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            conn.executescript(SCHEMA)
            with conn:
                yield conn

    def apply(self, event: dict) -> dict:
        captured = validate_event(event)
        encoded = canonical(event)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        source, chart = event["source_id"], event["chart_id"]
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            duplicate = conn.execute("SELECT * FROM events WHERE source_id=? AND event_id=?", (source, event["event_id"])).fetchone()
            if duplicate:
                if duplicate["digest"] != digest:
                    raise SnapshotConflict("event_id was reused with different content")
                return {"event_pk": duplicate["id"], "inserted": False, "disposition": duplicate["disposition"]}
            reused = conn.execute("SELECT 1 FROM events WHERE source_id=? AND chart_id=? AND event_sequence=?", (source, chart, event["event_sequence"])).fetchone()
            if reused:
                raise SnapshotConflict("event_sequence was reused")
            head = conn.execute("SELECT e.* FROM heads h JOIN events e ON e.id=h.event_pk WHERE h.source_id=? AND h.chart_id=?", (source, chart)).fetchone()
            disposition = "applied"
            if head and event["event_sequence"] < head["event_sequence"]:
                disposition = "superseded"
            elif event["mode"] == "delta":
                if not head or event["stream_id"] != head["stream_id"] or event["previous_event_id"] != head["event_id"]:
                    raise MissingBase("missing predecessor; replay or request a baseline")
                prior = json.loads(head["payload"])
                if event["symbol"] != prior["symbol"] or event["settings_version"] != prior["settings_version"] or event["sma_applied_price"] != prior["sma_applied_price"]:
                    raise ValidationError("symbol or settings changed without a baseline")
            if disposition == "applied" and head and captured < head["captured_at"]:
                raise ValidationError("capture clock moved backwards")
            received = now_utc()
            cursor = conn.execute("INSERT INTO events(source_id,chart_id,symbol,event_id,event_sequence,stream_id,captured_at,received_at,digest,disposition,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (source, chart, event["symbol"], event["event_id"], event["event_sequence"], event["stream_id"], captured, received, digest, disposition, encoded))
            pk = cursor.lastrowid
            if disposition == "applied":
                scope = (source, chart, event["symbol"], event["settings_version"])
                deletes = set(event["objects_delete"])
                if event["mode"] == "baseline":
                    present = {obj["name"] for obj in event["objects_upsert"]}
                    existing = conn.execute("SELECT entity_key FROM entities WHERE source_id=? AND chart_id=? AND symbol=? AND settings=? AND kind='object' AND payload IS NOT NULL", scope)
                    deletes.update(row[0] for row in existing if row[0] not in present)
                for bar in event["bars_upsert"]:
                    self._entity(conn, scope, "bar", bar["timeframe"] + "|" + utc_timestamp(bar["open_time"]), bar, pk)
                for obj in event["objects_upsert"]:
                    self._entity(conn, scope, "object", obj["name"], obj, pk)
                for name in deletes:
                    self._entity(conn, scope, "object", name, None, pk)
                conn.execute("INSERT INTO heads VALUES(?,?,?) ON CONFLICT(source_id,chart_id) DO UPDATE SET event_pk=excluded.event_pk", (source, chart, pk))
                for request in event["request_ids"]:
                    conn.execute("UPDATE refresh_requests SET status='complete',completed_event=? WHERE id=? AND source_id=? AND chart_id=? AND symbol=? AND status='pending' AND issued_at<=? AND expires_at>=? AND expires_at>=?",
                        (pk, request, source, chart, event["symbol"], captured, captured, received))
            return {"event_pk": pk, "inserted": True, "disposition": disposition}

    @staticmethod
    def _entity(conn, scope, kind, key, payload, pk):
        old = conn.execute("SELECT * FROM entities WHERE source_id=? AND chart_id=? AND symbol=? AND settings=? AND kind=? AND entity_key=?", (*scope, kind, key)).fetchone()
        encoded = None if payload is None else canonical(payload)
        if (old and old["payload"] == encoded) or (not old and payload is None):
            return
        birth = old["birth_event"] if old and old["payload"] is not None else pk
        conn.execute("INSERT INTO revisions VALUES(?,?,?,?,?,?,?,?,?)", (pk, *scope, kind, key, birth, encoded))
        conn.execute("INSERT INTO entities VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(source_id,chart_id,symbol,settings,kind,entity_key) DO UPDATE SET event_pk=excluded.event_pk,birth_event=excluded.birth_event,payload=excluded.payload",
            (*scope, kind, key, pk, birth, encoded))

    def context(self, source: str, chart: str, symbol: str, limit: int = 50, event_pk: int | None = None, as_of: str | None = None) -> dict:
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValidationError("bars_per_timeframe must be 1..200")
        return self._context(source, chart, symbol, limit, event_pk, as_of)

    def review_context(self, source: str, chart: str, symbol: str, *, event_pk: int) -> dict:
        return self._context(source, chart, symbol, 1440, event_pk, None)

    def analysis_context(self, source: str, chart: str, symbol: str, limits: dict[str, int]) -> dict:
        return self._context(source, chart, symbol, limits, None, None)

    def _context(self, source, chart, symbol, limit, event_pk, as_of):
        safe_key(source)
        safe_key(chart)
        text(symbol, "symbol")
        if not self.path.exists():
            return {"status": "no_data"}
        with self.connection() as conn:
            sql = "SELECT * FROM events WHERE source_id=? AND chart_id=? AND symbol=? AND disposition='applied'"
            args = [source, chart, symbol]
            if event_pk is not None:
                sql += " AND id=?"
                args.append(event_pk)
            if as_of is not None:
                sql += " AND captured_at<=?"
                args.append(utc_timestamp(as_of))
            head = conn.execute(sql + " ORDER BY event_sequence DESC LIMIT 1", args).fetchone()
            if not head:
                return {"status": "no_data"}
            observation = json.loads(head["payload"])
            scope = (source, chart, symbol, observation["settings_version"])
            # A fixed event cutoff prevents later revisions from changing this context.
            rows = conn.execute("""SELECT r.* FROM revisions r JOIN (
                SELECT kind,entity_key,MAX(event_pk) AS pk FROM revisions
                WHERE source_id=? AND chart_id=? AND symbol=? AND settings=? AND event_pk<=?
                GROUP BY kind,entity_key) latest
                ON r.event_pk=latest.pk AND r.kind=latest.kind AND r.entity_key=latest.entity_key
                WHERE r.payload IS NOT NULL""", (*scope, head["id"])).fetchall()
            bars, objects = {}, []
            for row in rows:
                value = json.loads(row["payload"])
                if row["kind"] == "bar":
                    bars.setdefault(value["timeframe"], []).append(value)
                else:
                    objects.append({"object_ref": f"{source}/{chart}/{row['birth_event']}/{row['entity_key']}", **value})
            for frame, entries in bars.items():
                entries.sort(key=lambda b: utc_timestamp(b["open_time"]), reverse=True)
                cutoff = limit.get(frame, 0) if isinstance(limit, dict) else limit
                del entries[cutoff:]
            if isinstance(limit, dict):
                bars = {frame: entries for frame, entries in bars.items() if frame in limit}
            objects.sort(key=lambda o: o["name"])
            content = {"bars": bars, "objects": objects, "settings_version": observation["settings_version"]}
            return {
                "status": "ok", "source_id": source, "chart_id": chart, "symbol": symbol,
                "event_pk": head["id"], "event_id": head["event_id"], "captured_at": head["captured_at"],
                "received_at": head["received_at"], "observation_status": observation["observation_status"],
                "sma_applied_price": observation["sma_applied_price"], **content,
                "fingerprint": hashlib.sha256(canonical(content).encode("utf-8")).hexdigest(),
            }

    def create_request(self, source: str, chart: str, symbol: str, mode: str = "delta", ttl: int = 30) -> dict:
        safe_key(source)
        safe_key(chart)
        text(symbol, "symbol")
        if mode not in ("delta", "baseline") or not 1 <= ttl <= 60:
            raise ValidationError("invalid refresh mode or TTL")
        now = datetime.now(timezone.utc)
        rid = "r" + uuid.uuid4().hex
        with self.connection() as conn:
            conn.execute("INSERT INTO refresh_requests VALUES(?,?,?,?,?,?,?,'pending',NULL,NULL)",
                (rid, source, chart, symbol, now.replace(microsecond=0).isoformat(timespec="microseconds"), (now + timedelta(seconds=ttl)).isoformat(timespec="microseconds"), mode))
        return self.request(rid)

    def request(self, rid: str) -> dict:
        safe_key(rid)
        with self.connection() as conn:
            row = conn.execute("SELECT * FROM refresh_requests WHERE id=?", (rid,)).fetchone()
            if not row:
                return {"status": "not_found", "id": rid}
            result = dict(row)
            if result["status"] == "pending" and result["expires_at"] < now_utc():
                result["status"] = "timeout"
            return result

    def targets(self) -> list[dict]:
        if not self.path.exists():
            return []
        with self.connection() as conn:
            return [dict(row) for row in conn.execute("SELECT e.source_id,e.chart_id,e.symbol,e.captured_at,e.event_id FROM heads h JOIN events e ON e.id=h.event_pk")]
