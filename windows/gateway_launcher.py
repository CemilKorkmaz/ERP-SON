"""ForgeOS Gateway Windows prototype: explicit local simulation, no production secrets."""
from __future__ import annotations

import argparse
from copy import deepcopy
import json
import os
import re
import sqlite3
import sys
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlsplit

VERSION = "1.0.0-pilot.1"
DEMO = {
  "tenant_id": "demo-tenant",
  "factory_id": "demo-factory",
  "gateway_id": "demo-gateway",
  "source": "simulation",
  "transport": "http",
  "poll_interval_seconds": 2,
  "timeout_seconds": 5,
  "http_timeout_seconds": 8,
  "http_connect_timeout_seconds": 5,
  "http_read_timeout_seconds": 8,
  "http_write_timeout_seconds": 8,
  "http_pool_timeout_seconds": 5,
  "http_max_connections": 4,
  "http_max_keepalive_connections": 4,
  "batch_size": 100,
  "max_concurrency": 2,
  "live_flush_interval_seconds": 0.25,
  "flush_interval_seconds": 1,
  "heartbeat_interval_seconds": 30,
  "metrics_interval_seconds": 10,
  "reconnect_delay_seconds": 1,
  "reconnect_max_seconds": 60,
  "machines": [
    {
      "machine_id": "furnace-melt-01",
      "tags": [
        {
          "name": "temperature_actual",
          "node_id": "ns=2;s=furnace-melt-01.temperature_actual"
        },
        {
          "name": "temperature_target",
          "node_id": "ns=2;s=furnace-melt-01.temperature_target"
        },
        {
          "name": "burner_active",
          "node_id": "ns=2;s=furnace-melt-01.burner_active"
        },
        {
          "name": "gas_total_nm3",
          "node_id": "ns=2;s=furnace-melt-01.gas_total_nm3"
        },
        {
          "name": "energy_total_kwh",
          "node_id": "ns=2;s=furnace-melt-01.energy_total_kwh"
        },
        {
          "name": "machine_state",
          "node_id": "ns=2;s=furnace-melt-01.machine_state"
        },
        {
          "name": "alarm_active",
          "node_id": "ns=2;s=furnace-melt-01.alarm_active"
        },
        {
          "name": "sensor_quality",
          "node_id": "ns=2;s=furnace-melt-01.sensor_quality"
        }
      ]
    },
    {
      "machine_id": "furnace-hold-01",
      "tags": [
        {
          "name": "temperature_actual",
          "node_id": "ns=2;s=furnace-hold-01.temperature_actual"
        },
        {
          "name": "temperature_target",
          "node_id": "ns=2;s=furnace-hold-01.temperature_target"
        },
        {
          "name": "burner_active",
          "node_id": "ns=2;s=furnace-hold-01.burner_active"
        },
        {
          "name": "gas_total_nm3",
          "node_id": "ns=2;s=furnace-hold-01.gas_total_nm3"
        },
        {
          "name": "energy_total_kwh",
          "node_id": "ns=2;s=furnace-hold-01.energy_total_kwh"
        },
        {
          "name": "machine_state",
          "node_id": "ns=2;s=furnace-hold-01.machine_state"
        },
        {
          "name": "alarm_active",
          "node_id": "ns=2;s=furnace-hold-01.alarm_active"
        },
        {
          "name": "sensor_quality",
          "node_id": "ns=2;s=furnace-hold-01.sensor_quality"
        }
      ]
    },
    {
      "machine_id": "furnace-homo-01",
      "tags": [
        {
          "name": "temperature_actual",
          "node_id": "ns=2;s=furnace-homo-01.temperature_actual"
        },
        {
          "name": "temperature_target",
          "node_id": "ns=2;s=furnace-homo-01.temperature_target"
        },
        {
          "name": "burner_active",
          "node_id": "ns=2;s=furnace-homo-01.burner_active"
        },
        {
          "name": "gas_total_nm3",
          "node_id": "ns=2;s=furnace-homo-01.gas_total_nm3"
        },
        {
          "name": "energy_total_kwh",
          "node_id": "ns=2;s=furnace-homo-01.energy_total_kwh"
        },
        {
          "name": "machine_state",
          "node_id": "ns=2;s=furnace-homo-01.machine_state"
        },
        {
          "name": "alarm_active",
          "node_id": "ns=2;s=furnace-homo-01.alarm_active"
        },
        {
          "name": "sensor_quality",
          "node_id": "ns=2;s=furnace-homo-01.sensor_quality"
        }
      ]
    }
  ]
}

# The original Windows pilot exposed only the aggregate alarm bit.
LEGACY_MACHINES = deepcopy(DEMO["machines"])
for machine in DEMO["machines"]:
    for tag in ("gas_pressure_alarm", "motor_fault_alarm", "high_temperature_alarm"):
        machine["tags"].append({"name": tag, "node_id": f"ns=2;s={machine['machine_id']}.{tag}"})


def output(data):
    print(json.dumps(data, ensure_ascii=True), flush=True)

PORTS = {"opcua": 4840, "modbus_tcp": 15020, "s7": 11102}


def pilot_profile(protocol):
    if protocol == "opcua":
        return DEMO
    if protocol not in PORTS:
        raise ValueError("Unknown protocol")
    profile = deepcopy(DEMO)
    profile["input_protocol"] = protocol
    stride = 2 if protocol == "s7" else 1
    for i, machine in enumerate(profile["machines"]):
        base = i * 10 * stride
        tags = []
        for j, name in enumerate(("temperature_actual", "temperature_target", "gas_total_nm3", "energy_total_kwh")):
            tags.append(dict(name=name, type="float32", address=base+2*j*stride, read_only=True, db=1))
        for bit, name in enumerate(("burner_active", "alarm_active", "gas_pressure_alarm",
                                    "motor_fault_alarm", "high_temperature_alarm")):
            tags.append(dict(name=name, type="bool", address=base+8*stride, bit=bit, read_only=True, db=1))
        machine["tags"] = tags
    return profile


def pilot_endpoint(protocol, port):
    if protocol == "opcua":
        return f"opc.tcp://127.0.0.1:{port}/freeopcua/server/"
    if port < 1024:
        raise ValueError("Use a simulation port")
    return f"tcp://127.0.0.1:{port}"


def init_demo(path: Path, opcua_port: int, api_port: int, protocol="opcua") -> None:
    if not all(1 <= p <= 65535 for p in (opcua_port, api_port)):
        raise ValueError("Invalid port")
    path.parent.mkdir(parents=True, exist_ok=True)
    config = {**pilot_profile(protocol), "endpoint": pilot_endpoint(protocol, opcua_port),
              "backend_url": f"http://127.0.0.1:{api_port}",
              "sqlite_path": str(path.parent / "gateway.sqlite3"),
              "shutdown_status_path": str(path.parent / "shutdown.json")}
    with path.open("x", encoding="utf-8") as stream:
        json.dump(config, stream, indent=2)
    output({"status":"created","config":str(path)})

def validate(path: Path) -> dict:
    config = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise ValueError("Invalid configuration")
    protocol = config.get("input_protocol", "opcua")
    profile = pilot_profile(protocol)
    allowed = set(profile) | {"endpoint","backend_url","sqlite_path","shutdown_status_path"}
    if set(config) != allowed:
        raise ValueError("Only generated demo configuration is supported")
    interval = config["poll_interval_seconds"]
    if type(interval) is not int or not 1 <= interval <= 60:
        raise ValueError("Polling interval must be an integer from 1 to 60 seconds")
    # Accept only the exact legacy map. Upgrade in memory without touching queued data.
    if config["machines"] == LEGACY_MACHINES:
        config["machines"] = deepcopy(DEMO["machines"])
    for key in profile:
        if key != "poll_interval_seconds" and config[key] != profile[key]:
            raise ValueError("Prototype requires the generated simulation profile")
    if protocol != "opcua":
        from gateway.field_reader import validate as validate_field
        validate_field(config)
    source = ("endpoint","opc.tcp","/freeopcua/server/") if protocol=="opcua" else ("endpoint","tcp","")
    for key,scheme,expected_path in (source,("backend_url","http","")):
        address=urlsplit(config[key])
        if (address.scheme!=scheme or address.hostname!="127.0.0.1" or
            not address.port or address.username is not None or address.password is not None or
            address.path!=expected_path or address.query or address.fragment):
            raise ValueError("Prototype is loopback-only")
    for key,filename in (("sqlite_path","gateway.sqlite3"),("shutdown_status_path","shutdown.json")):
        if Path(config[key]).resolve() != (path.parent/filename).resolve() or (path.parent/filename).is_symlink():
            raise ValueError("Demo data must stay beside the configuration")
    return config

@contextmanager
def queue_lock(folder: Path):
    # Windows kernel locks release on process exit, including crash.
    if os.name != "nt":
        raise RuntimeError("This launcher is Windows-only")
    import msvcrt
    with (folder/"gateway.lock").open("a+b") as handle:
        if handle.seek(0, os.SEEK_END) == 0:
            handle.write(b"0"); handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            yield
        finally:
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)

def update_demo(path: Path, opcua_port: int, api_port: int, interval: int) -> None:
    if not all(1 <= p <= 65535 for p in (opcua_port, api_port)):
        raise ValueError("Invalid port")
    if type(interval) is not int or not 1 <= interval <= 60:
        raise ValueError("Invalid polling interval")
    with queue_lock(path.parent):
        config = validate(path)
        endpoint = pilot_endpoint(config.get("input_protocol","opcua"), opcua_port)
        backend = f"http://127.0.0.1:{api_port}"
        if endpoint != config["endpoint"] or backend != config["backend_url"]:
            # Never reroute persisted measurements to a different endpoint.
            db = Path(config["sqlite_path"])
            if db.exists():
                with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=3)) as conn:
                    for table in ("outbound", "error_queue"):
                        if conn.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone():
                            raise ValueError("Endpoint changes require an empty queue and error queue")
        config.update(endpoint=endpoint, backend_url=backend, poll_interval_seconds=interval)
        # Write on the same volume, flush, validate, then atomically replace.
        temp = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                             prefix=".config-", suffix=".json", delete=False) as stream:
                temp = Path(stream.name)
                json.dump(config, stream, indent=2)
                stream.flush()
                os.fsync(stream.fileno())
            validate(temp)
            os.replace(temp, path)
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)
    output({"status":"updated","poll_interval_seconds":interval})


def self_test():
    from gateway.core import StoreAndForward
    from asyncua import Client
    import httpx, certifi, paho.mqtt.client, mqtt_protocol, mqtt_runtime
    from cryptography.hazmat.primitives import hashes
    with tempfile.TemporaryDirectory(prefix="forgeos-selftest-") as folder:
        path=Path(folder)/"selftest.sqlite3"
        store=StoreAndForward(str(path))
        try:
            assert store.metrics()["pending"] == 0
            with closing(sqlite3.connect(path)) as db:
                assert db.execute("PRAGMA integrity_check").fetchone()[0]=="ok"
        finally:
            store.close()
    assert Path(certifi.where()).is_file()
    assert hashes.SHA256().digest_size == 32
    assert Client and httpx.Client
    output({"status":"passed","version":VERSION,"frozen":bool(getattr(sys,"frozen",False)),"sqlite":"ok","imports":"ok"})

def main():
    parser=argparse.ArgumentParser(description="ForgeOS Gateway — Windows simulation-only prototype")
    parser.add_argument("--version",action="version",version=VERSION)
    commands=parser.add_subparsers(dest="command",required=True)
    commands.add_parser("self-test")
    commissioning=commands.add_parser("commissioning-preflight");commissioning.add_argument("--config",required=True,type=Path)
    auth=commands.add_parser("commissioning-auth");auth.add_argument("--config",required=True,type=Path)
    auth.add_argument("--stored-token",action="store_true")
    for name in ("credential-store","credential-status","credential-delete"):
        item=commands.add_parser(name);item.add_argument("--config",required=True,type=Path)
    save=commands.add_parser("save-production-profile");save.add_argument("--config",required=True,type=Path)
    production=commands.add_parser("run-production");production.add_argument("--config",required=True,type=Path)
    production.add_argument("--stop-file",required=True,type=Path)
    production.add_argument("--stored-token",action="store_true")
    init=commands.add_parser("init-demo");init.add_argument("--config",required=True,type=Path)
    init.add_argument("--protocol", choices=tuple(PORTS), default="opcua")
    init.add_argument("--opcua-port","--input-port",type=int);init.add_argument("--api-port",type=int,default=8000)
    check=commands.add_parser("check-config");check.add_argument("--config",required=True,type=Path)
    check.add_argument("--show-machines", action="store_true")
    edit=commands.add_parser("update-demo");edit.add_argument("--config",required=True,type=Path)
    edit.add_argument("--opcua-port",required=True,type=int);edit.add_argument("--api-port",required=True,type=int)
    edit.add_argument("--poll-interval",required=True,type=int)
    run=commands.add_parser("run");run.add_argument("--config",required=True,type=Path)
    run.add_argument("--stop-file",type=Path,help="Optional unique stop request file in the config directory")
    args=parser.parse_args()
    try:
        if args.command=="self-test":
            self_test();return 0
        path=args.config.resolve()
        if args.command=="save-production-profile":
            from windows.production_runtime import save_profile
            raw=sys.stdin.read(262145)
            if len(raw)>262144 or args.config.is_symlink():
                raise ValueError("Invalid profile input")
            save_profile(path,raw,queue_lock)
            output({"status":"saved"});return 0
        if args.command in {"credential-status","credential-delete"}:
            from windows.credential_store import manage
            if args.config.is_symlink():
                raise ValueError("Invalid profile path")
            output(manage(path,args.command.split("-")[1],queue_lock));return 0
        if args.command in {"commissioning-auth","run-production","credential-store"}:
            from windows.commissioning import verify_gateway
            import getpass
            import warnings
            if args.config.is_symlink():
                raise ValueError("Invalid profile path")
            if getattr(args,"stored_token",False):
                token=None
            elif sys.stdin.isatty():
                with warnings.catch_warnings():
                    warnings.simplefilter("error", getpass.GetPassWarning)
                    token=getpass.getpass("Gateway token: ")
            else:
                token=sys.stdin.readline(1026).rstrip("\r\n")
            if args.command=="credential-store":
                from windows.credential_store import manage
                output(manage(path,"store",queue_lock,token));return 0
            if args.command=="commissioning-auth":
                if token is None:
                    from windows.credential_store import verify_stored
                    output(verify_stored(path,queue_lock));return 0
                output(verify_gateway(path,token));return 0
            from windows.production_runtime import run_production
            stop=args.stop_file.absolute()
            if not re.fullmatch(r"stop-[0-9a-f]{32}\.request", stop.name):
                raise ValueError("Use a fresh unique stop marker")
            run_production(path,token,stop,queue_lock);return 0
        if args.command=="commissioning-preflight":
            from windows.commissioning import preflight
            output(preflight(path));return 0
        if args.command=="init-demo":
            init_demo(path,PORTS[args.protocol] if args.opcua_port is None else args.opcua_port,args.api_port,args.protocol);return 0
        if args.command=="update-demo":
            update_demo(path,args.opcua_port,args.api_port,args.poll_interval);return 0
        if args.command=="check-config":
            config = validate(path)
            result = {"status": "valid", "mode": "simulation", "transport": "http"}
            if args.show_machines:
                result["machines"] = config["machines"]
            output(result)
            return 0
        stop=args.stop_file.resolve() if args.stop_file else None
        if stop and (stop.parent!=path.parent or not re.fullmatch(r"stop(?:-[0-9a-f]{32})?\.request", stop.name) or stop.exists()):
            raise ValueError("Use a new stop request file beside config")
        # This prototype must not inherit production auth or route via a proxy.
        os.environ["APP_ENV"]="local"
        os.environ["GATEWAY_TOKEN"]="demo-gateway-token"
        for key in list(os.environ):
            if key.lower() in {"http_proxy","https_proxy","all_proxy","no_proxy"}:
                os.environ.pop(key,None)
        os.environ["NO_PROXY"]="127.0.0.1,localhost"
        from gateway.core import run_http_gateway
        with queue_lock(path.parent):
            config = validate(path)
            run_http_gateway(str(path), config_override=config, stop_requested=stop.exists if stop else None)
        return 0
    except Exception as exc:
        output({"status":"error","category":type(exc).__name__})
        return 1

if __name__ == "__main__":
    sys.exit(main())
