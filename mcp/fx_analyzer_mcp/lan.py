"""Private LAN MCP: Streamable HTTP over TLS with a shared bearer token."""

import argparse
import hmac
import ipaddress
import os
import tomllib
from dataclasses import dataclass
from pathlib import Path

import uvicorn
from mcp.server.transport_security import TransportSecuritySettings
from starlette.responses import JSONResponse


@dataclass
class Network:
    host: str
    port: int
    certificate: Path
    private_key: Path
    token_file: Path


def load_network(filename: Path) -> Network:
    filename = filename.resolve()
    data = tomllib.loads(filename.read_text(encoding="utf-8-sig"))["network"]
    host = data["host"]
    address = ipaddress.ip_address(host)
    if address.version != 4 or address.is_unspecified or address.is_multicast or not address.is_private:
        raise ValueError("bind to a specific private IPv4 address or loopback")
    port = data["port"]
    if type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError("network.port must be 1024..65535")
    def path(key):
        value = Path(data[key])
        return value if value.is_absolute() else filename.parent / value
    return Network(host, port, path("certificate"), path("private_key"), path("token_file"))


class BearerAuth:
    def __init__(self, app, token: str):
        if len(token) < 32 or not token.isascii() or any(c.isspace() for c in token):
            raise ValueError("invalid LAN token")
        self.app = app
        self.expected = ("Bearer " + token).encode("ascii")

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = [v for k, v in scope.get("headers", []) if k.lower() == b"authorization"]
            if len(headers) != 1 or not hmac.compare_digest(headers[0], self.expected):
                await JSONResponse({"error": "unauthorized"}, status_code=401,
                    headers={"WWW-Authenticate": "Bearer"})(scope, receive, send)
                return
        await self.app(scope, receive, send)


def create_app(network: Network):
    from .server import mcp
    token = network.token_file.read_text(encoding="ascii").strip()
    allowed = [f"{network.host}:{network.port}"]
    app = mcp.streamable_http_app(host=network.host, stateless_http=True, json_response=True,
        max_request_body_size=2 * 1024 * 1024,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=True,
            allowed_hosts=allowed, allowed_origins=[f"https://{network.host}:{network.port}"]))
    # Wrapping the complete app preserves its lifespan (unlike mounting it).
    from .ea_endpoints import EaDispatch
    return BearerAuth(EaDispatch(app), token)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--listen-all", action="store_true",
        help="listen on all container interfaces while retaining the configured HTTPS host")
    args = parser.parse_args()
    os.environ["FX_ANALYZER_CONFIG"] = str(args.config.resolve())
    network = load_network(args.config)
    for path in (network.certificate, network.private_key, network.token_file):
        if not path.is_file():
            parser.error(f"missing LAN credential file: {path.name}; run Setup.ps1")
    from .service import singleton
    with singleton(args.config.resolve().parent / "mcp-lan.lock"):
        uvicorn.run(create_app(network), host="0.0.0.0" if args.listen_all else network.host, port=network.port,
            ssl_certfile=str(network.certificate), ssl_keyfile=str(network.private_key),
            access_log=False, log_level="warning")


if __name__ == "__main__":
    main()
