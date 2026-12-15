"""Run the MCP service, workflow API and Codex in one container."""
import os
import signal
import subprocess
from pathlib import Path
from threading import Event
from time import monotonic


def main():
    shutdown = Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: shutdown.set())

    config = os.environ["FX_ANALYZER_CONFIG"]
    services = [
        (["fx-analyzer-lan", "--config", config, "--listen-all"], {}),
        (["python", "/app/workflow_api.py"], {}),
        (["node", "/app/runner.mjs"], {
            "user": 1000, "group": 1000, "extra_groups": [],
            "env": {**os.environ, "HOME": "/home/node", "CODEX_HOME": "/home/node/.codex",
                    "FX_CODEX_HOST": "127.0.0.1", "FX_CODEX_PORT": "8081"},
        }),
    ]
    tunnel = None
    retry_tunnel_at = 0
    tunnel_bin = Path("/runtime/tunnel/tunnel-client-runtime")
    tunnel_config = Path("/credentials/tunnel-config.json")
    processes = []
    try:
        for command, options in services:
            processes.append(subprocess.Popen(command, start_new_session=True, **options))
        while not shutdown.wait(0.5):
            if tunnel is not None and tunnel.poll() is not None:
                print(f"Tunnel exited ({tunnel.returncode}); retrying in 10 seconds", flush=True)
                tunnel = None
                retry_tunnel_at = monotonic() + 10
            if tunnel is None and monotonic() >= retry_tunnel_at and tunnel_bin.is_file() and tunnel_config.is_file():
                try:
                    tunnel = subprocess.Popen(
                        [str(tunnel_bin), "run", "--config", str(tunnel_config)],
                        start_new_session=True,
                    )
                except OSError as error:
                    print(f"Tunnel could not start: {error.strerror}", flush=True)
                    retry_tunnel_at = monotonic() + 10
            for process in processes:
                if process.poll() is not None:
                    print(f"Service exited: {process.args[0]} ({process.returncode})", flush=True)
                    return 1
        return 0
    finally:
        if tunnel is not None:
            processes.append(tunnel)
        for process in processes:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
        for process in processes:
            try:
                process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()


if __name__ == "__main__":
    raise SystemExit(main())
