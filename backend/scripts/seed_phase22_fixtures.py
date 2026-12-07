"""Idempotently seed only fixed Phase 2.2 simulation fixtures in the authorized project.

Use a separate, short-lived fixture/migration credential; never pass it to the API runtime.
This script creates no Auth users and never deletes/rewrites unrelated rows.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
EXPECTED_REF = "dycumykhciwzplyiqftz"
EXPECTED_REVISION = "91485b87d171"

MACHINES_A = [
    ("furnace-melt-01", "Eritme Fırını 01", "aluminum_melting_furnace"),
    ("furnace-hold-01", "Bekletme Fırını 01", "holding_furnace"),
    ("furnace-homo-01", "Homojenizasyon Fırını 01", "homogenization_furnace"),
]
MACHINES_B = [("phase22-test-b-machine-01", "Test B Fırını 01", "aluminum_melting_furnace")]
TAGS = [
    ("temperature_actual", "Anlık sıcaklık", "float", "degC"),
    ("temperature_target", "Hedef sıcaklık", "float", "degC"),
    ("burner_active", "Brülör durumu", "boolean", None),
    ("gas_total_nm3", "Toplam gaz tüketimi", "float", "Nm3"),
    ("energy_total_kwh", "Toplam enerji", "float", "kWh"),
    ("machine_state", "Makine durumu", "string", None),
    ("alarm_active", "Simülasyon alarm durumu", "boolean", None),
    ("sensor_quality", "Simülatör kalite alanı", "string", None),
]


def stable_id(name: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"erp-son/phase22/{name}"))


def ensure_entity(db, model, entity_id: str, attrs: dict, immutable: tuple[str, ...], counters: dict) -> object:
    row = db.get(model, entity_id)
    if row is None:
        row = model(id=entity_id, **attrs)
        db.add(row)
        counters["created"] += 1
        db.flush()
        return row
    for field in immutable:
        if getattr(row, field) != attrs[field]:
            raise RuntimeError(f"Fixture ID collision in {model.__tablename__}.{field}; transaction will roll back.")
    counters["existing"] += 1
    return row


def seed_fixtures(db, gateway_token: str) -> tuple[dict, dict]:
    """Fixture logic is unit-tested on disposable SQLite; caller owns transaction/commit."""
    from backend.app.models import Factory, Gateway, Machine, PlcDevice, Role, Tag, TagMapping, Tenant

    counters = {"created": 0, "existing": 0}
    token_hash = hashlib.sha256(gateway_token.encode("utf-8")).hexdigest()
    configurations = []
    tenants = [
        ("phase22-int-tenant-a", "ERP-SON Integration Test A", "phase22-int-factory-a",
         "Sanal Alüminyum Üretim Tesisi", "phase22-sim-gateway-a", "phase22-opcua-plc-a",
         MACHINES_A),
        ("phase22-int-tenant-b", "ERP-SON Integration Test B", "phase22-int-factory-b",
         "Sanal Test Tesisi B", "phase22-sim-gateway-b", "phase22-opcua-plc-b",
         MACHINES_B),
    ]
    for tenant_id, tenant_name, factory_id, factory_name, gateway_id, plc_id, machine_rows in tenants:
        ensure_entity(db, Tenant, tenant_id,
            {"name": tenant_name, "slug": tenant_id, "is_active": True}, ("name", "slug"), counters)
        ensure_entity(db, Factory, factory_id,
            {"tenant_id": tenant_id, "name": factory_name, "timezone": "Europe/Istanbul", "is_active": True},
            ("tenant_id", "name"), counters)
        gateway = ensure_entity(db, Gateway, gateway_id,
            {"tenant_id": tenant_id, "factory_id": factory_id, "name": "Phase 2.2 Simulation Gateway",
             "credential_hash": token_hash, "software_version": "phase2.2-test"},
            ("tenant_id", "factory_id", "name"), counters)
        if gateway.credential_hash != token_hash:
            gateway.credential_hash = token_hash
        ensure_entity(db, PlcDevice, plc_id,
            {"tenant_id": tenant_id, "factory_id": factory_id, "gateway_id": gateway_id,
             "name": "OPC-UA-SIMULATOR-001" if tenant_id.endswith("a") else "OPC-UA-SIMULATOR-002",
             "protocol": "opcua", "endpoint": "opc.tcp://127.0.0.1:4840/freeopcua/server/",
             "is_read_only": True}, ("tenant_id", "factory_id", "gateway_id", "name", "endpoint"), counters)
        for role_code, role_name in (("tenant_admin", "Integration Test Administrator"),
                                     ("viewer", "Integration Test Viewer")):
            role = db.query(Role).filter_by(tenant_id=tenant_id, code=role_code).one_or_none()
            if role is None:
                db.add(Role(tenant_id=tenant_id, code=role_code, name=role_name, is_system=False))
                counters["created"] += 1
            elif role.name != role_name:
                raise RuntimeError("Existing Phase 2.2 fixture role differs; transaction will roll back.")
            else:
                counters["existing"] += 1
        db.flush()
        machine_ids = []
        for machine_id, machine_name, machine_type in machine_rows:
            ensure_entity(db, Machine, machine_id,
                {"tenant_id": tenant_id, "factory_id": factory_id, "gateway_id": gateway_id,
                 "plc_device_id": plc_id, "name": machine_name, "machine_type": machine_type,
                 "is_active": True}, ("tenant_id", "factory_id", "gateway_id", "plc_device_id", "name"), counters)
            machine_ids.append(machine_id)
            for tag_name, display, data_type, unit in TAGS:
                tag_id = stable_id(f"tag/{machine_id}/{tag_name}")
                ensure_entity(db, Tag, tag_id,
                    {"tenant_id": tenant_id, "machine_id": machine_id, "name": tag_name,
                     "display_name": display, "data_type": data_type, "unit": unit,
                     "description": "Synthetic simulator fixture; not factory process data."},
                    ("tenant_id", "machine_id", "name", "display_name"), counters)
                mapping_id = stable_id(f"mapping/{machine_id}/{tag_name}")
                ensure_entity(db, TagMapping, mapping_id,
                    {"tenant_id": tenant_id, "machine_id": machine_id, "tag_id": tag_id,
                     "plc_device_id": plc_id, "node_id": f"ns=2;s={machine_id}.{tag_name}",
                     "mapping_version": 1}, ("tenant_id", "machine_id", "tag_id", "plc_device_id", "node_id"), counters)
        if tenant_id.endswith("a"):
            configurations.append({"tenant_id": tenant_id, "factory_id": factory_id,
                "gateway_id": gateway_id, "machine_ids": machine_ids})

    gateway_config = {
        "tenant_id": "phase22-int-tenant-a", "factory_id": "phase22-int-factory-a",
        "gateway_id": "phase22-sim-gateway-a", "source": "simulation",
        "endpoint": "opc.tcp://127.0.0.1:4840/freeopcua/server/", "transport": "http",
        "backend_url": "http://127.0.0.1:8000", "poll_interval_seconds": 2,
        "timeout_seconds": 5, "sqlite_path": "gateway-data/phase22-cloud-gateway.sqlite3",
        "machines": [{"machine_id": machine_id, "tags": [
            {"name": tag_name, "node_id": f"ns=2;s={machine_id}.{tag_name}"} for tag_name, *_ in TAGS
        ]} for machine_id, _, _ in MACHINES_A],
    }
    return counters, gateway_config


def validate_environment() -> tuple[str, str]:
    from backend.scripts.local_env import load_cloud_local_env
    load_cloud_local_env(ROOT)
    if os.getenv("ERPSON_CLOUD_TEST_ENABLE") != "1":
        raise RuntimeError("Set ERPSON_CLOUD_TEST_ENABLE=1 to opt in; no connection attempted.")
    if os.getenv("ERPSON_ALLOW_FIXTURE_WRITES") != "YES":
        raise RuntimeError("Set ERPSON_ALLOW_FIXTURE_WRITES=YES to explicitly authorize these synthetic inserts.")
    if os.getenv("ERPSON_SUPABASE_PROJECT_REF") != EXPECTED_REF:
        raise RuntimeError(f"ERPSON_SUPABASE_PROJECT_REF must equal {EXPECTED_REF}.")
    expected_url = f"https://{EXPECTED_REF}.supabase.co"
    if os.getenv("SUPABASE_URL", "").rstrip("/") != expected_url:
        raise RuntimeError("SUPABASE_URL does not match the authorized ERP-SON project.")
    raw_url = os.getenv("ERPSON_FIXTURE_DATABASE_URL", "")
    host = os.getenv("ERPSON_EXPECTED_DB_HOST", "").strip()
    if not raw_url or not host:
        raise RuntimeError("Set ERPSON_FIXTURE_DATABASE_URL and exact ERPSON_EXPECTED_DB_HOST securely.")
    from sqlalchemy.engine import make_url
    parsed = make_url(raw_url)
    query = dict(parsed.query)
    if not parsed.drivername.startswith("postgresql") or parsed.host != host:
        raise RuntimeError("Fixture DSN is not PostgreSQL or its host differs from the explicitly expected host.")
    if query.get("sslmode") != "verify-full" or not query.get("sslrootcert") or not Path(str(query["sslrootcert"])).is_file():
        raise RuntimeError("Fixture DSN must use sslmode=verify-full and an existing sslrootcert CA bundle.")
    if os.getenv("ERPSON_FIXTURE_DB_ROLE", "") == "":
        raise RuntimeError("Set ERPSON_FIXTURE_DB_ROLE to the intended one-time fixture/migration role name.")
    return raw_url, host


def main() -> int:
    try:
        database_url, expected_host = validate_environment()
        os.environ["DATABASE_URL"] = database_url
        from sqlalchemy import text
        from backend.app.database import SessionLocal, engine
        from backend.app.models import Base
        with engine.connect() as conn:
            version, role, superuser, revision = conn.execute(text("""
                SELECT current_setting('server_version'), current_user, r.rolsuper,
                       (SELECT version_num FROM public.alembic_version LIMIT 1)
                FROM pg_roles r WHERE r.rolname=current_user
            """)).one()
            if role != os.environ["ERPSON_FIXTURE_DB_ROLE"]:
                raise RuntimeError("Connected DB role differs from ERPSON_FIXTURE_DB_ROLE; refusing fixture writes.")
            if revision != EXPECTED_REVISION:
                raise RuntimeError(f"Remote Alembic revision is {revision}; expected {EXPECTED_REVISION}.")
            if superuser:
                raise RuntimeError("Fixture DSN is a PostgreSQL superuser; use the separate non-superuser fixture/migration owner role.")
        if set(Base.metadata.tables) - set(__import__("sqlalchemy").inspect(engine).get_table_names(schema="public")):
            raise RuntimeError("Remote schema is missing application tables; no fixture writes performed.")
        token = os.getenv("GATEWAY_TOKEN", "")
        if len(token) < 32:
            raise RuntimeError("GATEWAY_TOKEN must be a unique random value of at least 32 characters; never use the demo token.")
        with SessionLocal() as db:
            counters, config = seed_fixtures(db, token)
            db.commit()
        config_path = ROOT / "gateway/config.phase22-cloud.json"
        config_path.write_text(json.dumps(config, indent=2), encoding="utf-8")
        try:
            config_path.chmod(0o600)
        except OSError:
            pass
        print(json.dumps({"ok": True, "project_ref": EXPECTED_REF, "db_host": expected_host,
            "postgres_version": version, "fixture_role": role, "superuser": bool(superuser),
            "alembic_revision": revision, "created_rows": counters["created"],
            "existing_rows": counters["existing"], "tenant_count": 2,
            "factory_count": 2, "machine_count": len(MACHINES_A) + len(MACHINES_B),
            "gateway_count": 2, "plc_device_count": 2, "generated_config": str(config_path.relative_to(ROOT)),
            "auth_users_created": 0, "secrets_printed": False}, indent=2))
        return 0
    except Exception as exc:
        try:
            from sqlalchemy.exc import SQLAlchemyError
        except ImportError:
            SQLAlchemyError = ()
        if SQLAlchemyError and isinstance(exc, SQLAlchemyError):
            detail = f"database operation failed ({type(exc).__name__}); connection details redacted"
        else:
            detail = str(exc)
        print(f"Fixture seed stopped safely: {detail}", file=sys.stderr)
        return 2
    finally:
        try:
            from backend.app.database import engine
            engine.dispose()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
