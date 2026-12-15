"""Expose only the current Codex run's data through a local stdio MCP server."""
import argparse
from itertools import islice
import json
from pathlib import Path

from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

parser = argparse.ArgumentParser()
parser.add_argument("directory", type=Path)
directory = parser.parse_args().directory
data = json.loads((directory / "market-context.json").read_text(encoding="utf-8"))
server = MCPServer("FX analysis input")


@server.tool(annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False))
def market_manifest() -> dict:
    """Read current chart metadata, predictions, hand-drawn lines and available candle series."""
    return {**data, "charts": [
        {**chart, "bars": {frame: {"count": series["count"]} for frame, series in chart["bars"].items()}}
        for chart in data["charts"]
    ]}


@server.tool(annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False))
def market_candles(chart: int, frame: str, offset: int = 0, count: int = 100) -> dict:
    """Read candles newest-first for a 1-based chart number, in pages of up to 150."""
    if not 1 <= chart <= len(data["charts"]) or frame not in {"M5", "M15", "H1", "H4", "D1", "W1"}:
        raise ValueError("Unknown chart or timeframe")
    series = data["charts"][chart - 1]["bars"].get(frame)
    if not series or not 0 <= offset < series["count"] or not 1 <= count <= 150:
        raise ValueError("No candles or invalid page")
    path = directory / f"chart-{chart}-{frame}.jsonl"
    with path.open(encoding="utf-8") as stream:
        bars = [json.loads(line) for line in islice(stream, offset, offset + count)]
    return {"bars": bars, "total": series["count"], "offset": offset,
            "receipt": series["receipt"]}


if __name__ == "__main__":
    server.run(transport="stdio")