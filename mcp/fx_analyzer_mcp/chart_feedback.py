"""Import chart comments synced from the weekly review."""

import hashlib
import json
import re
from datetime import datetime, timezone

from .storage import TIMEFRAMES

FILENAME = re.compile(r"FX-Feedback-[a-f0-9-]{36}\.json")


def feedback_documents(folder):
    if folder is None:
        return
    folder = folder / "JSON"
    if not folder.is_dir():
        return
    for path in sorted(folder.glob("FX-Feedback-*.json")):
        if not FILENAME.fullmatch(path.name) or path.is_symlink():
            continue
        try:
            with path.open("rb") as stream:
                raw = stream.read(2_000_001)
            if len(raw) > 2_000_000:
                continue
            document = json.loads(raw)
        except (OSError, ValueError):
            continue
        if not isinstance(document, dict) or document.get("version") != 1:
            continue
        if isinstance(document.get("points"), list):
            yield path.stem.removeprefix("FX-Feedback-"), document


def collect_feedback(folder, knowledge, symbol, archived):
    active = {}
    for _, document in feedback_documents(folder):
        for point in document["points"][:500]:
            if not isinstance(point, dict) or point.get("frame") not in TIMEFRAMES:
                continue
            name, note = point.get("symbol"), point.get("note")
            if not isinstance(name, str) or not 1 <= len(name) <= 80 or not isinstance(note, str) or not 1 <= len(note.strip()) <= 4000 or "\x00" in note:
                continue
            try:
                at = datetime.fromtimestamp(point["time"] / 1000, timezone.utc).isoformat()
                rate = float(point["price"])
                if not 0 < rate < 1e18:
                    continue
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                continue
            frame = point["frame"]
            title = f"チャートへのフィードバック {name} {frame}"
            body = f"{name} / {frame} / {at} / {rate}\n\n{note}"
            revision = hashlib.sha256(body.encode("utf-8")).hexdigest()
            if revision not in archived:
                record = knowledge.save("discussion", title, body, ["チャートフィードバック"], [],
                                        role="user", source_reference=f"chart-feedback:{revision}")
                archived[revision] = record["id"]
            if name.rstrip("#") == symbol.rstrip("#"):
                active[revision] = {"id": archived[revision], "symbol": name, "timeframe": frame,
                                    "time": at, "price": rate, "comment": note}
    return sorted(active.values(), key=lambda item: item["time"], reverse=True)[:12]
