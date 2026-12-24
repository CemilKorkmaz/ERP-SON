"""Explicit, supervised production-profile runtime. No automatic provisioning."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import ssl
import tempfile

import certifi

from windows.commissioning import configure_secure_client, probe_opcua, validate, verify_gateway_config


def fingerprint(config):
    # Lock data routing, identities and mapping to the queue, including trust material.
    material = {k: v for k, v in config.items() if k != "poll_interval_seconds"}
    for key in ("client_certificate", "client_private_key", "server_certificate", "https_ca_file"):
        if material[key] is not None:
            material[key] = hashlib.sha256(Path(material[key]).read_bytes()).hexdigest()
    return hashlib.sha256(json.dumps(material, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def bind_queue(folder, binding):
    marker = folder / "profile-binding.json"
    if marker.is_symlink():
        raise ValueError("Invalid queue binding")
    if marker.exists():
        if json.loads(marker.read_text(encoding="utf-8")) != {"version": 1, "profile_sha256": binding}:
            raise ValueError("Queue belongs to a different production profile")
        return
    if any((folder / name).exists() for name in ("gateway.sqlite3", "gateway.sqlite3-wal",
                                                 "gateway.sqlite3-shm", "shutdown.json")):
        raise ValueError("Unbound production data")
    with marker.open("x", encoding="utf-8") as stream:
        json.dump({"version": 1, "profile_sha256": binding}, stream)
        stream.flush()
        os.fsync(stream.fileno())


def run_production(path, token, stop_file, queue_lock):
    from gateway.core import run_http_gateway
    folder = path.parent / "production-data"
    if folder.is_symlink():
        raise ValueError("Production folder must not be a symlink")
    folder.mkdir(exist_ok=True)
    if folder.resolve().parent != path.parent.resolve():
        raise ValueError("Invalid production folder")
    if stop_file.parent != folder or stop_file.exists() or stop_file.is_symlink():
        raise ValueError("Use a fresh stop marker in production-data")
    with queue_lock(folder):
        config = validate(path)
        for name in ("gateway.sqlite3", "gateway.sqlite3-wal", "gateway.sqlite3-shm", "shutdown.json"):
            if (folder / name).is_symlink():
                raise ValueError("Invalid production data path")
        binding = fingerprint(config)
        marker = folder / "profile-binding.json"
        if marker.is_symlink() or marker.exists():
            bind_queue(folder, binding)
        elif any((folder / name).exists() for name in ("gateway.sqlite3", "gateway.sqlite3-wal", "gateway.sqlite3-shm", "shutdown.json")):
            raise ValueError("Unbound production data")
        if token is None:
            from windows.credential_store import load_token
            token = load_token(path, config)
        # Authentication and real tag reads are mandatory before first collection.
        verify_gateway_config(config, token)
        asyncio.run(asyncio.wait_for(probe_opcua(config), timeout=60))
        if fingerprint(config) != binding:
            raise ValueError("Profile material changed during preflight")
        context = ssl.create_default_context(cafile=config["https_ca_file"] or certifi.where())
        bind_queue(folder, binding)

        async def configure(client):
            # Certificate files must not be silently replaced between reconnects.
            if fingerprint(config) != binding:
                raise ValueError("Profile material changed")
            await configure_secure_client(client, config)

        # Allow a pending commit to finish through a brief network stall, inside
        # the 10 s live acceptance budget. The default 8 s read timeout otherwise
        # discards the in-flight reply and starts a second transaction.
        # Keep FIFO and the existing retry schedule. Amortize cloud round trips
        # when many live samples become eligible together after an outage.
        runtime = {**config, "source": "opcua", "transport": "http",
                   "batch_size": 250, "live_flush_interval_seconds": .05,
                   "http_read_timeout_seconds": 9.8,
                   "sqlite_path": str(folder / "gateway.sqlite3"),
                   "shutdown_status_path": str(folder / "shutdown.json")}
        os.environ["GATEWAY_LOG_LEVEL"] = "INFO"
        run_http_gateway(str(path), config_override=runtime, gateway_token=token,
                         secure_http_context=context, configure_client=configure,
                         stop_requested=stop_file.exists, exclusive_queue_recovery=True)



def save_profile(path, raw, queue_lock):
    """Validate the proposed profile and atomically save under the runtime queue lock."""
    if path.is_symlink() or path.name != "commissioning.json":
        raise ValueError("Use commissioning.json in a dedicated profile directory")
    folder = path.parent / "production-data"
    if folder.is_symlink():
        raise ValueError("Invalid production folder")
    folder.mkdir(parents=True, exist_ok=True)
    if folder.resolve().parent != path.parent.resolve():
        raise ValueError("Invalid production folder")
    with queue_lock(folder):
        temp = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                             prefix=".profile-", suffix=".json", delete=False) as stream:
                temp = Path(stream.name)
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            config = validate(temp)
            marker = folder / "profile-binding.json"
            if marker.is_symlink() or marker.exists():
                bind_queue(folder, fingerprint(config))
            elif any((folder / name).exists() for name in ("gateway.sqlite3", "gateway.sqlite3-wal",
                                                           "gateway.sqlite3-shm", "shutdown.json")):
                raise ValueError("Unbound production data")
            os.replace(temp, path)
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)
