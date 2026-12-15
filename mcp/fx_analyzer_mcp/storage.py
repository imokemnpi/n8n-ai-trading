"""Validated, immutable MT4 snapshots in SQLite; no MCP dependency."""

import hashlib
import json
import math
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

LEGACY_TIMEFRAMES = ("M5", "M15", "H1", "H4", "D1", "W1")
TIMEFRAMES = ("M1", *LEGACY_TIMEFRAMES)
MAX_BARS = 500 * len(TIMEFRAMES)
MAX_BYTES = 2 * 1024 * 1024
DEFAULT_DB = Path(__file__).resolve().parents[2] / "data" / "fx-analyzer.sqlite3"


class ValidationError(ValueError):
    """The incoming snapshot does not satisfy the contract."""


class SnapshotConflict(ValueError):
    """An existing event ID was reused for different content."""


def database_path() -> Path:
    return Path(os.environ.get("FX_ANALYZER_DB", str(DEFAULT_DB))).resolve()


def utc_timestamp(value: object) -> str:
    if not isinstance(value, str):
        raise ValidationError("timestamp must be an ISO 8601 string with UTC offset")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("missing offset")
        return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except (ValueError, OverflowError) as exc:
        raise ValidationError("timestamp must include a valid UTC offset") from exc


def fields(value: object, required: set[str], optional: set[str] = frozenset()) -> None:
    if not isinstance(value, dict):
        raise ValidationError("expected a JSON object")
    if required - value.keys() or value.keys() - required - optional:
        raise ValidationError(f"required fields: {sorted(required)}; optional: {sorted(optional)}")


def text(value: object, name: str, limit: int = 200, empty: bool = False) -> None:
    if not isinstance(value, str) or len(value) > limit or (not empty and not value.strip()):
        raise ValidationError(f"invalid {name}")


def number(value: object, name: str) -> None:
    try:
        valid = type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        valid = False
    if not valid:
        raise ValidationError(f"{name} must be a finite number")


def validate_snapshot(payload: object, *, allow_empty_bars: bool = False) -> str:
    fields(payload, {
        "schema_version", "source_id", "event_id", "captured_at", "symbol",
        "chart_id", "chart_timeframe", "sma_applied_price", "bars", "objects",
    })
    if type(payload["schema_version"]) is not int or payload["schema_version"] != 1:
        raise ValidationError("schema_version must be 1")
    for key in ("source_id", "event_id", "symbol", "chart_id"):
        text(payload[key], key)
    captured = utc_timestamp(payload["captured_at"])
    if payload["chart_timeframe"] not in TIMEFRAMES:
        raise ValidationError("unsupported chart_timeframe")
    if payload["sma_applied_price"] not in ("close", "open", "high", "low", "median", "typical", "weighted"):
        raise ValidationError("unsupported sma_applied_price")
    bars, objects = payload["bars"], payload["objects"]
    min_bars = 0 if allow_empty_bars else 1
    if not isinstance(bars, list) or not min_bars <= len(bars) <= MAX_BARS:
        raise ValidationError(f"bars must contain {min_bars}..{MAX_BARS} entries")
    if not isinstance(objects, list) or len(objects) > 1000:
        raise ValidationError("objects must contain at most 1000 entries")
    seen_bars = set()
    for bar in bars:
        fields(bar, {"timeframe", "open_time", "is_closed", "open", "high", "low", "close", "sma21", "sma75"})
        if bar["timeframe"] not in TIMEFRAMES or type(bar["is_closed"]) is not bool:
            raise ValidationError("invalid bar timeframe or is_closed")
        opened = utc_timestamp(bar["open_time"])
        if opened > captured:
            raise ValidationError("bar open_time cannot be after captured_at")
        identity = (bar["timeframe"], opened)
        if identity in seen_bars:
            raise ValidationError("duplicate bar within snapshot")
        seen_bars.add(identity)
        for key in ("open", "high", "low", "close"):
            number(bar[key], key)
        if not bar["low"] <= min(bar["open"], bar["close"]) <= max(bar["open"], bar["close"]) <= bar["high"]:
            raise ValidationError("invalid OHLC range")
        for key in ("sma21", "sma75"):
            if bar[key] is not None:
                number(bar[key], key)
    names = set()
    for obj in objects:
        fields(obj, {"name", "kind", "description", "anchors"}, {"direction", "entry_timeframe", "record_kind", "ray_right"})
        text(obj["name"], "object name")
        text(obj["description"], "description", limit=8000, empty=True)
        if obj["name"] in names:
            raise ValidationError("duplicate object name within chart")
        names.add(obj["name"])
        expected = {"arrow": 1, "horizontal_line": 1, "trend_line": 2}
        if not isinstance(obj["kind"], str) or obj["kind"] not in expected:
            raise ValidationError("unsupported object kind")
        anchors = obj["anchors"]
        if not isinstance(anchors, list) or len(anchors) != expected[obj["kind"]]:
            raise ValidationError("incorrect number of anchors")
        for anchor in anchors:
            fields(anchor, {"price"}, {"time"})
            number(anchor["price"], "anchor price")
            if obj["kind"] != "horizontal_line" and "time" not in anchor:
                raise ValidationError("arrow/trend anchors require time")
            if "time" in anchor:
                utc_timestamp(anchor["time"])
        if "direction" in obj and obj["direction"] not in ("buy", "sell", "unknown"):
            raise ValidationError("invalid direction")
        if "entry_timeframe" in obj and obj["entry_timeframe"] not in (*TIMEFRAMES, None):
            raise ValidationError("invalid entry_timeframe")
        if "record_kind" in obj and obj["record_kind"] not in ("actual", "candidate", "retrospective", "unknown"):
            raise ValidationError("invalid record_kind")
        if "ray_right" in obj and (obj["kind"] != "trend_line" or type(obj["ray_right"]) is not bool):
            raise ValidationError("ray_right must be a boolean on a trend_line")
    return captured


def _unique_keys(pairs: list) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def decode_snapshot(raw: bytes) -> dict:
    if len(raw) > MAX_BYTES:
        raise ValidationError("snapshot exceeds 2 MiB")
    try:
        value = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique_keys)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise ValidationError("invalid UTF-8 JSON") from exc
    validate_snapshot(value)
    return value


class SnapshotStore:
    def __init__(self, path: Path | str | None = None):
        self.path = Path(path) if path is not None else database_path()

    def save(self, payload: dict) -> dict:
        captured = validate_snapshot(payload)
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if len(encoded.encode("utf-8")) > MAX_BYTES:
            raise ValidationError("snapshot exceeds 2 MiB")
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # The unique constraint makes retry handling atomic across concurrent requests.
        with closing(sqlite3.connect(self.path, timeout=10)) as conn, conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS snapshots (
                id INTEGER PRIMARY KEY, source_id TEXT NOT NULL, event_id TEXT NOT NULL,
                symbol TEXT NOT NULL, chart_id TEXT NOT NULL, captured_at TEXT NOT NULL,
                received_at TEXT NOT NULL, digest TEXT NOT NULL, payload TEXT NOT NULL,
                UNIQUE(source_id, event_id))""")
            conn.execute("CREATE INDEX IF NOT EXISTS snapshots_lookup ON snapshots(symbol, captured_at DESC)")
            received = datetime.now(timezone.utc).isoformat(timespec="microseconds")
            cursor = conn.execute(
                "INSERT OR IGNORE INTO snapshots(source_id,event_id,symbol,chart_id,captured_at,received_at,digest,payload) VALUES(?,?,?,?,?,?,?,?)",
                (payload["source_id"], payload["event_id"], payload["symbol"], payload["chart_id"], captured, received, digest, encoded),
            )
            inserted = cursor.rowcount == 1
            row = conn.execute("SELECT id,digest,received_at FROM snapshots WHERE source_id=? AND event_id=?", (payload["source_id"], payload["event_id"])).fetchone()
            if row[1] != digest:
                raise SnapshotConflict("event_id already exists with different content; use a new event_id for edits")
            return {"id": row[0], "inserted": inserted, "received_at": row[2]}

    def recent(self, symbol: str, limit: int = 5, source_id: str | None = None, chart_id: str | None = None, as_of: str | None = None) -> list[dict]:
        text(symbol, "symbol")
        if type(limit) is not int or not 1 <= limit <= 20:
            raise ValidationError("limit must be 1..20")
        conditions, values = ["symbol = ?"], [symbol]
        for key, value in (("source_id", source_id), ("chart_id", chart_id)):
            if value is not None:
                text(value, key)
                conditions.append(f"{key} = ?")
                values.append(value)
        if as_of is not None:
            conditions.append("captured_at <= ?")
            values.append(utc_timestamp(as_of))
        if not self.path.exists():
            return []
        with closing(sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)) as conn:
            rows = conn.execute(
                "SELECT id,received_at,payload FROM snapshots WHERE " + " AND ".join(conditions) + " ORDER BY captured_at DESC,id DESC LIMIT ?",
                (*values, limit),
            ).fetchall()
        return [{"id": row[0], "received_at": row[1], "snapshot": json.loads(row[2])} for row in rows]
