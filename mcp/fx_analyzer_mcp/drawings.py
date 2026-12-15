"""On-demand drawing snapshots and the MT4 chart projection."""
import hashlib
import json
from datetime import datetime, timezone, timedelta

from .bridge import FileBridge, atomic_write
from .deltas import canonical, safe_key
from .locking import singleton
from .storage import MAX_BYTES, ValidationError, _unique_keys, fields, utc_timestamp, validate_snapshot

ARROWS = {"arrow", "up", "down", "buy", "sell", "thumb_up", "thumb_down", "stop", "check", "left_price", "right_price"}
MAX_DRAWING_BYTES = 256 * 1024


def _hex(value):
    return value.encode("utf-16-be").hex()


def _epoch(value):
    return int(datetime.fromisoformat(utc_timestamp(value)).timestamp())


def _snapshot(raw):
    try:
        if len(raw.encode("utf-8")) > MAX_DRAWING_BYTES:
            raise ValidationError("drawing snapshot exceeds 256 KiB")
        data = json.loads(raw, object_pairs_hook=_unique_keys)
        fields(data, {"schema_version", "chart_id", "symbol", "chart_timeframe", "captured_at", "object_count", "objects"})
        if type(data["schema_version"]) is not int or data["schema_version"] != 1:
            raise ValidationError("invalid drawing schema")
        safe_key(data["chart_id"])
        captured = datetime.fromisoformat(utc_timestamp(data["captured_at"]))
        if captured < datetime(2000, 1, 1, tzinfo=timezone.utc) or captured > datetime.now(timezone.utc) + timedelta(minutes=5):
            raise ValidationError("check the main PC clock")
        data["captured_at"] = captured.isoformat(timespec="microseconds")
        objects = data["objects"]
        if not isinstance(objects, list) or len(objects) > 500:
            raise ValidationError("drawing list must contain at most 500 objects")
        count = data.pop("object_count")
        if type(count) is not int or count != len(objects):
            raise ValidationError("drawing list is incomplete")
        bare = []
        for obj in objects:
            fields(obj, {"name", "kind", "description", "anchors", "color", "width", "style"}, {"ray_right", "direction", "arrow_type", "arrow_code", "record_kind"})
            if (type(obj["color"]) is not int or not 0 <= obj["color"] <= 0xFFFFFF
                    or type(obj["width"]) is not int or not 1 <= obj["width"] <= 5
                    or type(obj["style"]) is not int or not 0 <= obj["style"] <= 4):
                raise ValidationError("invalid drawing style")
            if obj["kind"] == "arrow":
                if not isinstance(obj.get("arrow_type"), str) or obj["arrow_type"] not in ARROWS or type(obj.get("arrow_code")) is not int or not 0 <= obj["arrow_code"] <= 255:
                    raise ValidationError("invalid arrow type/code")
            elif {"arrow_type", "arrow_code", "direction"} & obj.keys():
                raise ValidationError("arrow attributes on a line")
            bare.append({k: v for k, v in obj.items() if k not in ("color", "width", "style", "arrow_type", "arrow_code")})
        validate_snapshot(dict(data, source_id="main-drawings", event_id="drawing", bars=[], objects=bare, sma_applied_price="close"), allow_empty_bars=True)
        for obj in objects:
            _hex(obj["name"])
            _hex(obj["description"])
            if "\0" in obj["description"] or any("time" in p and not 946684800 <= _epoch(p["time"]) <= 32503680000 for p in obj["anchors"]):
                raise ValidationError("invalid description or anchor date")
        return data
    except (KeyError, TypeError, ValueError, OverflowError, RecursionError) as exc:
        if isinstance(exc, ValidationError):
            raise
        raise ValidationError("invalid drawing snapshot") from exc


class DrawingBridge:
    def __init__(self, config):
        self.bridge = FileBridge(config)
        self.config = config

    def _folder(self, source_id, chart_id):
        return self.bridge.chart_folder(source_id, chart_id) / "drawings"

    def _destination(self, incoming, source_id, chart_id):
        symbol = incoming["symbol"]
        configured = [t for t in self.config.targets if t["symbol"] == symbol]
        if (source_id is None) != (chart_id is None):
            raise ValidationError("provide both destination IDs or omit both")
        explicit = None
        if source_id is not None:
            explicit = {"source_id": safe_key(source_id), "chart_id": safe_key(chart_id), "symbol": symbol}
            if explicit in configured:
                return explicit
        observed = [
            {key: row[key] for key in ("source_id", "chart_id", "symbol")}
            for row in self.bridge.store.targets() if row["symbol"] == symbol
        ]
        candidates = list({(t["source_id"], t["chart_id"]): t for t in configured + observed}.values())
        paired = []
        for target in candidates:
            previous = self.get(**target)
            if previous is not None and previous["chart_id"] == incoming["chart_id"]:
                paired.append(target)
        choices = paired or configured or observed
        if len(choices) != 1:
            raise ValidationError("no unique drawing destination; collect from the Sub-PC EA or configure an explicit target")
        if explicit is not None and choices[0] != explicit:
            raise ValidationError("requested drawing destination does not match the resolved target")
        return choices[0]

    def publish(self, source_id, chart_id, symbol, raw):
        incoming = _snapshot(raw)
        if incoming["symbol"] != symbol:
            raise ValidationError("main and sub chart symbols must match")
        target = self._destination(incoming, source_id, chart_id)
        source_id, chart_id = target["source_id"], target["chart_id"]
        incoming["objects"].sort(key=lambda obj: obj["name"])
        revision = hashlib.sha256(canonical(incoming).encode("utf-8")).hexdigest()
        folder = self._folder(source_id, chart_id)
        with singleton(folder / "publish.lock"):
            old = self.get(source_id, chart_id, symbol)
            if old is not None:
                if old["chart_id"] != incoming["chart_id"]:
                    raise ValidationError("destination already paired with another main chart")
                if old["revision"] == revision:
                    return self._summary(old) | {"destination": target}
                if datetime.fromisoformat(incoming["captured_at"]) <= datetime.fromisoformat(old["captured_at"]):
                    raise ValidationError("drawing snapshot is stale or conflicts with the current snapshot")
            record = dict(incoming, revision=revision)
            rows = [f"{revision}\t{_hex(symbol)}\t{len(incoming['objects'])}",
                    json.dumps(record, ensure_ascii=True, separators=(",", ":"), allow_nan=False)]
            for obj in incoming["objects"]:
                one, *rest = obj["anchors"]
                two = rest[0] if rest else {"price": 0}
                name = hashlib.sha256(obj["name"].encode()).hexdigest()[:32]
                rows.append("\t".join(map(str, (name, obj.get("arrow_type", obj["kind"]),
                    _epoch(one["time"]) if "time" in one else 0, format(one["price"], ".17f"),
                    _epoch(two["time"]) if "time" in two else 0, format(two["price"], ".17f"),
                    int(obj.get("ray_right", False)), obj["color"], obj["width"], obj["style"],
                    obj.get("arrow_code", 0), "x" + _hex(obj["description"])))))
            blob = ("\r\n".join(rows) + "\r\n").encode("ascii")
            if len(blob) > MAX_BYTES:
                raise ValidationError("drawing inbox exceeds 2 MiB")
            atomic_write(folder / "latest.txt", blob)
            return self._summary(self.get(source_id, chart_id, symbol)) | {"destination": target}

    @staticmethod
    def _summary(record):
        return {key: record[key] for key in ("revision", "symbol", "chart_id", "captured_at", "projection")} | {"count": len(record["objects"])}

    def get(self, source_id, chart_id, symbol):
        folder = self._folder(source_id, chart_id)
        try:
            with (folder / "latest.txt").open(encoding="ascii") as stream:
                stream.readline(512)
                record = json.loads(stream.readline(MAX_BYTES))
        except FileNotFoundError:
            return None
        if record["symbol"] != symbol:
            return None
        try:
            applied = (folder / "applied.txt").read_text(encoding="ascii").strip()
        except OSError:
            applied = ""
        return dict(record, projection="applied" if applied == record["revision"] else "pending")

    def attach(self, context):
        if context.get("status") == "ok":
            record = self.get(*(context[key] for key in ("source_id", "chart_id", "symbol")))
            if record is not None:
                context["main_pc_drawings"] = record
        return context
