"""Plain HTTPS endpoints for the Main-PC drawing EA (MT4 WebRequest), behind the LAN bearer token.

POST /ea/drawings           body = the EA's drawing snapshot JSON (same as MT4-tmp/<ChartKey>.json)
GET  /ea/forecast?symbol=X  latest AI direction row, in the forecast.tsv format the EA panel reads
                            &rows=2: two lines, Claude (forecast.tsv) then Codex (forecast-codex.tsv); "-" for none
POST /ea/practice           one finished practice trade (practice EA); relayed to the workflow API
"""
import http.client
import json

from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Route, Router
from starlette.concurrency import run_in_threadpool

from .bridge import load_config
from .deltas import canonical
from .drawings import DrawingBridge, MAX_DRAWING_BYTES, _snapshot
from .storage import ValidationError


def _objects(record):
    return canonical(sorted(record["objects"], key=lambda obj: obj["name"]))


def publish_drawings(raw: str) -> dict:
    bridge = DrawingBridge(load_config())
    incoming = _snapshot(raw)
    target = bridge._destination(incoming, None, None)
    old = bridge.get(**target)
    # A timeframe switch or EA reload re-saves the same objects with a new timestamp. Skip it, so the
    # Sub-PC EA does not redraw everything for nothing.
    if old is not None and old["chart_id"] == incoming["chart_id"] and _objects(old) == _objects(incoming):
        return bridge._summary(old) | {"destination": target, "unchanged": True}
    return bridge.publish(None, None, incoming["symbol"], raw) | {"unchanged": False}


FORECAST_FILES = {"claude": "forecast.tsv", "codex": "forecast-codex.tsv"}


def read_forecast(symbol: str, forecaster: str = "claude") -> str | None:
    config = load_config()
    targets = [t for t in config.targets if t["symbol"] == symbol]
    if len(targets) != 1:
        return None
    path = config.bridge_root / targets[0]["source_id"] / targets[0]["chart_id"] / FORECAST_FILES[forecaster]
    try:
        row = path.read_text(encoding="utf-8-sig").strip()
    except OSError:
        return None
    return row if row.split("\t")[:2] == ["2", symbol] else None


async def drawings(request: Request):
    body = await request.body()
    if len(body) > MAX_DRAWING_BYTES:
        return JSONResponse({"error": "drawing snapshot exceeds 256 KiB"}, status_code=413)
    try:
        result = await run_in_threadpool(publish_drawings, body.decode("utf-8"))
    except (ValidationError, UnicodeDecodeError) as error:
        return JSONResponse({"error": str(error)}, status_code=422)
    return JSONResponse(result)


async def forecast(request: Request):
    symbol = request.query_params.get("symbol", "")
    if not symbol or len(symbol) > 40:
        return JSONResponse({"error": "symbol required"}, status_code=400)
    if request.query_params.get("rows") == "2":
        # The two-row panel: Claude on top, Codex below. Older EAs never send rows=2 and get one row.
        rows = [await run_in_threadpool(read_forecast, symbol, name) for name in ("claude", "codex")]
        if rows == [None, None]:
            return Response(status_code=204)
        return PlainTextResponse("".join((row or "-") + "\n" for row in rows))
    row = await run_in_threadpool(read_forecast, symbol)
    if row is None:
        return Response(status_code=204)
    return PlainTextResponse(row + "\n")


def relay_practice(body: bytes) -> tuple[int, bytes]:
    """The account database belongs to the workflow API in the same container."""
    conn = http.client.HTTPConnection("127.0.0.1", 8080, timeout=10)
    try:
        conn.request("POST", "/account/practice", body=body, headers={"Content-Type": "application/json"})
        reply = conn.getresponse()
        return reply.status, reply.read()
    except (OSError, http.client.HTTPException):
        return 503, b'{"error":"account_unavailable"}'
    finally:
        conn.close()


async def practice(request: Request):
    body = await request.body()
    if not body or len(body) > 64 * 1024:
        return JSONResponse({"error": "invalid practice trade size"}, status_code=413)
    status, reply = await run_in_threadpool(relay_practice, body)
    # 422 tells the EA not to resend (the trade itself is invalid); 503 means try again later.
    return Response(reply, status_code=422 if status == 400 else status, media_type="application/json")


router = Router(routes=[
    Route("/ea/drawings", drawings, methods=["POST"]),
    Route("/ea/forecast", forecast, methods=["GET"]),
    Route("/ea/practice", practice, methods=["POST"]),
])


class EaDispatch:
    """Send /ea/* to the EA router and everything else to the MCP app (keeps the MCP lifespan)."""

    def __init__(self, mcp_app):
        self.mcp_app = mcp_app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope.get("path", "").startswith("/ea/"):
            await router(scope, receive, send)
            return
        await self.mcp_app(scope, receive, send)
