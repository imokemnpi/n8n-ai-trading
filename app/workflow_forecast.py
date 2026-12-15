"""Publish n8n Codex direction conclusions for the MT4 EA."""
from datetime import datetime, timedelta, timezone
from threading import Lock

from fx_analyzer_mcp.bridge import atomic_write

FRAMES = ("D1", "H1", "H4", "W1")
DIRECTIONS = {"up", "down", "neutral"}
LOCK = Lock()


def publish_directions(config, request, verdict, filename="forecast.tsv"):
    """Claude writes forecast.tsv (also read by the Sub PC EA); Codex writes forecast-codex.tsv."""
    slot = datetime.fromisoformat(request["slot"])
    now = datetime.now(timezone.utc)
    expiry = int((slot + timedelta(hours=6, minutes=10)).timestamp())
    if slot > now or expiry <= now.timestamp():
        return 0

    fresh = {
        (chart.get("source_id"), chart.get("chart_id"), chart.get("symbol"))
        for chart in request["marketContext"]["charts"] if chart.get("freshness") == "ready"
    }
    directions = {entry["symbol"]: entry for entry in verdict["directions"]}
    count = 0
    with LOCK:
        for target in config.targets:
            source, chart, symbol = (target[key] for key in ("source_id", "chart_id", "symbol"))
            if (source, chart, symbol) not in fresh or symbol not in directions:
                continue
            values = [directions[symbol][frame] for frame in FRAMES]
            if any(value not in DIRECTIONS for value in values) or any(c in symbol for c in "\t\r\n"):
                raise ValueError("Invalid forecast direction")
            path = config.bridge_root / source / chart / filename
            if path.is_file():
                prior = path.read_text(encoding="utf-8-sig").strip().split("\t")
                if len(prior) == 7 and prior[:2] == ["2", symbol] and prior[2].isdigit() and int(prior[2]) > expiry:
                    continue
            row = "\t".join(("2", symbol, str(expiry), *values)) + "\n"
            atomic_write(path, row.encode("utf-8"))
            count += 1
    return count