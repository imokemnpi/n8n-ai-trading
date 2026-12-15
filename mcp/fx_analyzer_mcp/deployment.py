"""Portable Windows setup, SQLite backups and source distribution bundles."""

import argparse
import hashlib
import ipaddress
import json
import os
import re
import secrets
import shutil
import sqlite3
import tempfile
import tomllib
import zipfile
from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .bridge import atomic_write
from .deltas import safe_key


def toml_string(value) -> str:
    return json.dumps(str(value), ensure_ascii=False)


def file_hash(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def configure(runtime: Path, bridge: Path, host: str, symbol: str, source="mt4-local", chart="chart-1", port=8766) -> Path:
    safe_key(source)
    safe_key(chart)
    address = ipaddress.ip_address(host)
    if address.version != 4 or not address.is_private or address.is_unspecified or address.is_multicast:
        raise ValueError("specify a private IPv4 address or 127.0.0.1")
    if not 1024 <= port <= 65535 or not symbol.strip() or len(symbol) > 200:
        raise ValueError("invalid port or symbol")
    runtime = runtime.resolve()
    config = runtime / "config.toml"
    if config.exists():
        raise FileExistsError("config.toml exists; preserve it or choose a new DataDir")
    tls = runtime / "secrets"
    tls.mkdir(parents=True, exist_ok=True)
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
    now = datetime.now(timezone.utc)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "FX Analyzer personal LAN CA")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name).public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=1825))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(x509.KeyUsage(False, False, False, False, False, True, True, False, False), critical=True)
        .sign(ca_key, hashes.SHA256()))
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    cert = (x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, host)]))
        .issuer_name(ca_name).public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=365))
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(address)]), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(ca_key, hashes.SHA256()))
    pem = ca.public_bytes(serialization.Encoding.PEM)
    atomic_write(runtime / "ca.pem", pem)
    atomic_write(tls / "server.pem", cert.public_bytes(serialization.Encoding.PEM) + pem)
    atomic_write(tls / "server-key.pem", key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    # The CA signing key is intentionally not kept. Reconfiguration generates new credentials.
    atomic_write(tls / "mcp-token.txt", (secrets.token_urlsafe(48) + "\n").encode("ascii"))
    body = f'''bridge_root = {toml_string(bridge.resolve())}
v2_db = "data/fx-analyzer-v2.sqlite3"

[[targets]]
source_id = {toml_string(source)}
chart_id = {toml_string(chart)}
symbol = {toml_string(symbol)}

[network]
host = {toml_string(host)}
port = {port}
certificate = "secrets/server.pem"
private_key = "secrets/server-key.pem"
token_file = "secrets/mcp-token.txt"

[analysis]
enabled = false
model = ""
command = []
timeout_seconds = 180
max_runs_per_day = 24
max_tick_age_seconds = 300
bars_per_timeframe = 50
'''
    atomic_write(config, body.encode("utf-8"))
    profile = {"url": f"https://{host}:{port}/mcp", "ca_sha256": hashlib.sha256(pem).hexdigest(),
        "ca_file": "ca.pem", "token_file": "mcp-token.txt", "certificate_expires": cert.not_valid_after_utc.isoformat()}
    atomic_write(runtime / "client-profile.json", json.dumps(profile, indent=2).encode("utf-8"))
    return config


def backup(database: Path, output: Path):
    if not database.is_file():
        raise FileNotFoundError("source database does not exist")
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("xb"):
        pass
    try:
        with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as src, closing(sqlite3.connect(output)) as dst:
            src.backup(dst)
            if dst.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise ValueError("backup integrity check failed")
    except Exception:
        output.unlink(missing_ok=True)
        raise


def backup_config(cfg, output: Path):
    from .analysis_store import ANALYSIS_SCHEMA
    # Snapshot analysis first so its chart event references exist in the later chart snapshot.
    with tempfile.TemporaryDirectory() as folder:
        analysis = Path(folder) / "analysis.sqlite3"
        if cfg.analysis_database.is_file():
            backup(cfg.analysis_database, analysis)
        backup(cfg.database, output)
        try:
            if analysis.is_file():
                with closing(sqlite3.connect(output)) as conn, conn:
                    conn.execute(ANALYSIS_SCHEMA)
                    conn.execute("ATTACH DATABASE ? AS saved_analysis", (str(analysis),))
                    conn.execute("INSERT OR REPLACE INTO main.analysis_jobs SELECT * FROM saved_analysis.analysis_jobs")
        except Exception:
            output.unlink(missing_ok=True)
            raise


def reset_restored_jobs(cfg):
    from .analysis_store import AnalysisStore
    analysis = AnalysisStore(cfg.analysis_database)
    analysis.migrate(cfg.database)
    with closing(sqlite3.connect(cfg.database)) as conn, conn:
        conn.execute("UPDATE refresh_requests SET status='timeout' WHERE status='pending'")
    with analysis.connection() as conn:
        conn.execute("UPDATE analysis_jobs SET status='failed',error='restored_from_backup' WHERE status IN ('scheduled','refreshing','ready','running')")


def restore(source: Path, config_path: Path):
    os.environ["FX_ANALYZER_CONFIG"] = str(config_path.resolve())
    from .bridge import load_config
    from .service import singleton
    cfg = load_config()
    # Refuse active collectors/LAN endpoints and never overwrite an existing DB.
    with singleton(cfg.bridge_root / "service.lock"), singleton(config_path.resolve().parent / "mcp-lan.lock"):
        if cfg.analysis_database.exists():
            raise FileExistsError("restore destination analysis database exists")
        backup(source, cfg.database)
        try:
            reset_restored_jobs(cfg)
        except Exception:
            cfg.database.unlink(missing_ok=True)
            cfg.analysis_database.unlink(missing_ok=True)
            raise
    return cfg.database

def export_state(config_path: Path, output: Path):
    os.environ["FX_ANALYZER_CONFIG"] = str(config_path.resolve())
    from .bridge import load_config
    from .service import singleton
    cfg = load_config()
    entries = {}
    # A migration snapshot must not race EA counter/outbox writes.
    with ExitStack() as locks, tempfile.TemporaryDirectory() as folder:
        locks.enter_context(singleton(cfg.bridge_root / "service.lock"))
        from .knowledge import KnowledgeStore
        knowledge = KnowledgeStore.from_config(cfg)
        if knowledge.root.exists():
            locks.enter_context(singleton(knowledge.root / "write.lock"))
            for path in knowledge.root.rglob("*.md"):
                if not path.is_symlink():
                    entries["knowledge/" + path.relative_to(knowledge.root).as_posix()] = path
        for directory in cfg.bridge_root.glob("*/*"):
            if not directory.is_dir():
                continue
            safe_key(directory.parent.name)
            safe_key(directory.name)
            locks.enter_context(singleton(directory / "instance.lock"))
            for path in [directory / "sequence.bin", *directory.glob("outbox/*.json")]:
                if path.is_file() and not path.is_symlink():
                    entries["bridge/" + path.relative_to(cfg.bridge_root).as_posix()] = path
        snapshot = Path(folder) / "market.sqlite3"
        backup_config(cfg, snapshot)
        import struct
        with closing(sqlite3.connect(snapshot)) as conn:
            for source, chart, maximum in conn.execute("SELECT source_id,chart_id,MAX(event_sequence) FROM events GROUP BY source_id,chart_id"):
                counter = cfg.bridge_root / safe_key(source) / safe_key(chart) / "sequence.bin"
                if not counter.is_file() or counter.stat().st_size != 8 or struct.unpack("<q", counter.read_bytes())[0] < maximum:
                    raise ValueError("EA sequence file is missing or behind the DB; retain the original counters before migration")
        entries["market.sqlite3"] = snapshot
        manifest = {name: file_hash(path) for name, path in entries.items()}
        output.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, path in entries.items():
                archive.write(path, name)
            archive.writestr("state-manifest.json", json.dumps(manifest))


def import_state(config_path: Path, source: Path):
    os.environ["FX_ANALYZER_CONFIG"] = str(config_path.resolve())
    from .bridge import load_config
    from .service import singleton
    cfg = load_config()
    from .knowledge import KnowledgeStore, ID, FOLDERS
    knowledge = KnowledgeStore.from_config(cfg)
    with singleton(cfg.bridge_root / "service.lock"), singleton(config_path.resolve().parent / "mcp-lan.lock"), singleton(knowledge.root / "write.lock"), tempfile.TemporaryDirectory() as folder, zipfile.ZipFile(source) as archive:
        manifest = json.loads(archive.read("state-manifest.json"))
        if not isinstance(manifest, dict) or "market.sqlite3" not in manifest:
            raise ValueError("invalid migration archive")
        staged = {}
        destinations = {}
        for index, (name, digest) in enumerate(manifest.items()):
            parts = name.split("/")
            if name == "market.sqlite3":
                destination = cfg.database
            elif parts[0] == "knowledge":
                if len(parts) == 4 and parts[1] == "history" and ID.fullmatch(parts[2]) and re.fullmatch(r"v[0-9]{6}\.md", parts[3]):
                    pass
                elif len(parts) == 3 and parts[1] in FOLDERS.values() and parts[2].endswith(".md") and ID.fullmatch(parts[2][:-3]):
                    pass
                else:
                    raise ValueError("unexpected knowledge archive path")
                destination = knowledge.root.joinpath(*parts[1:])
            else:
                if len(parts) not in (4, 5) or parts[0] != "bridge":
                    raise ValueError("unexpected archive path")
                safe_key(parts[1])
                safe_key(parts[2])
                if parts[3:] != ["sequence.bin"]:
                    if len(parts) != 5 or parts[3] != "outbox" or not parts[4].endswith(".json") or not parts[4][:-5].isdigit() or len(parts[4][:-5]) != 20:
                        raise ValueError("unexpected bridge archive path")
                destination = cfg.bridge_root.joinpath(*parts[1:])
            if destination.exists():
                raise FileExistsError("restore destination exists; use an empty destination")
            temp = Path(folder) / str(index)
            hasher = hashlib.sha256()
            with archive.open(name) as src, temp.open("wb") as dst:
                while chunk := src.read(1024 * 1024):
                    hasher.update(chunk)
                    dst.write(chunk)
            if hasher.hexdigest() != digest:
                raise ValueError("migration archive checksum mismatch")
            staged[name], destinations[name] = temp, destination
        if cfg.analysis_database.exists():
            raise FileExistsError("restore destination analysis database exists")
        # Validate DB before making any changes on the destination.
        with closing(sqlite3.connect(staged["market.sqlite3"].as_uri() + "?mode=ro", uri=True)) as conn:
            if conn.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise ValueError("invalid database backup")
            conn.execute("SELECT count(*) FROM events").fetchone()
        # Lock each target chart as well; live EAs must not be overwritten.
        with ExitStack() as locks:
            charts = {(path.parent if name.endswith("sequence.bin") else path.parent.parent) for name, path in destinations.items() if name.startswith("bridge/")}
            for chart in charts:
                locks.enter_context(singleton(chart / "instance.lock"))
            created = []
            try:
                for name, path in destinations.items():
                    path.parent.mkdir(parents=True, exist_ok=True)
                    # Exclusive creation protects against a concurrent writer.
                    with path.open("xb") as dst, staged[name].open("rb") as src:
                        created.append(path)
                        shutil.copyfileobj(src, dst)
                created.append(cfg.analysis_database)
                reset_restored_jobs(cfg)
            except Exception:
                for path in created:
                    path.unlink(missing_ok=True)
                raise
    return len(destinations)


def bundle(root: Path, output: Path, ea_binary: Path | None = None):
    root, output = root.resolve(), output.resolve()
    if output.exists():
        raise FileExistsError("bundle already exists")
    files = {}
    for pattern in ("mcp-server/src/**/*.py", "mcp-server/windows/*.ps1", "mcp-server/windows/*.cmd", "mcp-server/windows/*.vbs", "mcp-server/tests/*.py", "mt4-ea/src/*.mq4", "mt4-ea/src/*.mqh"):
        for path in root.glob(pattern):
            files[path.relative_to(root).as_posix()] = path
    for relative in ("mcp-server/pyproject.toml", "mcp-server/requirements-windows.lock.txt", "mcp-server/docs/windows-migration.md", "mcp-server/docs/knowledge.md", "mcp-server/docs/drawing-sync.md", "mt4-ea/build.ps1"):
        path = root / relative
        if not path.is_file():
            raise FileNotFoundError(relative)
        files[relative] = path
    files["README.md"] = root / "mcp-server/docs/windows-migration.md"
    files["mcp-server/examples/snapshot.json"] = root / "mcp-server/examples/snapshot.json"
    if ea_binary:
        compiled_source = ea_binary.with_suffix(".mq4")
        source = root / "mt4-ea/src/FxAnalyzerCollector.mq4"
        if not compiled_source.exists() or compiled_source.read_bytes() != source.read_bytes():
            raise ValueError("EX4 build input must match the packaged EA source")
        files["mt4-ea/FxAnalyzerCollector.ex4"] = ea_binary
    manifest = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in files.items()}
    output.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, path in files.items():
            archive.write(path, name)
        archive.writestr("SHA256SUMS.json", json.dumps(manifest, indent=2))
    return len(files)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    setup = sub.add_parser("configure")
    setup.add_argument("--runtime", type=Path, required=True)
    setup.add_argument("--bridge", type=Path, required=True)
    setup.add_argument("--host", default="127.0.0.1")
    setup.add_argument("--symbol", default="GOLD#")
    setup.add_argument("--port", type=int, default=8766)
    setup.add_argument("--source", default="mt4-local")
    setup.add_argument("--chart", default="chart-1")
    save = sub.add_parser("backup")
    backup_source = save.add_mutually_exclusive_group(required=True)
    backup_source.add_argument("--database", type=Path)
    backup_source.add_argument("--config", type=Path)
    save.add_argument("--output", type=Path, required=True)
    load = sub.add_parser("restore")
    load.add_argument("--database", type=Path, required=True)
    load.add_argument("--config", type=Path, required=True)
    pack = sub.add_parser("bundle")
    pack.add_argument("--root", type=Path, required=True)
    pack.add_argument("--output", type=Path, required=True)
    pack.add_argument("--ea-binary", type=Path)
    export = sub.add_parser("export-state")
    export.add_argument("--config", type=Path, required=True)
    export.add_argument("--output", type=Path, required=True)
    state = sub.add_parser("import-state")
    state.add_argument("--config", type=Path, required=True)
    state.add_argument("--archive", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "configure":
        print(configure(args.runtime, args.bridge, args.host, args.symbol, args.source, args.chart, args.port))
    elif args.action == "backup":
        if args.config:
            os.environ["FX_ANALYZER_CONFIG"] = str(args.config.resolve())
            from .bridge import load_config
            backup_config(load_config(), args.output)
        else:
            backup(args.database, args.output)
        print("SQLite backup verified")
    elif args.action == "restore":
        print(restore(args.database, args.config))
    elif args.action == "export-state":
        export_state(args.config, args.output)
        print("Migration archive created; keep it private")
    elif args.action == "import-state":
        print(json.dumps({"restored_files": import_state(args.config, args.archive)}))
    else:
        print(json.dumps({"files": bundle(args.root, args.output, args.ea_binary), "archive": str(args.output)}))


if __name__ == "__main__":
    main()
