"""Forward TCP 443 -> fx-analyzer:8766 unchanged (TLS passes through).

MT4 WebRequest only accepts the standard ports, and Docker Desktop cannot publish two host ports to the
same container port, so the Main-PC EA reaches the LAN server through this small relay.
"""
import asyncio
import os

LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "443"))
TARGET_HOST = os.environ.get("TARGET_HOST", "fx-analyzer")
TARGET_PORT = int(os.environ.get("TARGET_PORT", "8766"))


async def pipe(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except (ConnectionError, asyncio.CancelledError):
        pass
    finally:
        writer.close()


async def handle(client_reader, client_writer):
    try:
        server_reader, server_writer = await asyncio.wait_for(
            asyncio.open_connection(TARGET_HOST, TARGET_PORT), timeout=5)
    except (OSError, asyncio.TimeoutError):
        client_writer.close()
        return
    await asyncio.gather(pipe(client_reader, server_writer), pipe(server_reader, client_writer))


async def main():
    server = await asyncio.start_server(handle, "0.0.0.0", LISTEN_PORT)
    print(f"forwarding :{LISTEN_PORT} -> {TARGET_HOST}:{TARGET_PORT}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
