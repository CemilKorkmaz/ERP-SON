"""Idempotently repair only the telemetry ID sequence grants for a non-owner app role.

Usage: DATABASE_URL=... ERP_RUNTIME_ROLE=erp_runtime python -m backend.scripts.repair_telemetry_sequence
The DSN is read from the environment and is never printed. No data/schema is changed.
"""
from __future__ import annotations
import os
import re
import sys
from sqlalchemy import create_engine, text


def main() -> int:
    url = os.getenv("DATABASE_URL")
    role = os.getenv("ERP_RUNTIME_ROLE", "erp_runtime")
    if not url:
        print("DATABASE_URL must be set in the environment", file=sys.stderr)
        return 2
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", role):
        print("ERP_RUNTIME_ROLE must be a simple PostgreSQL role identifier", file=sys.stderr)
        return 2
    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.begin() as conn:
            info = conn.execute(text("""SELECT pg_get_serial_sequence('public.telemetry','id') AS seq,
                r.rolsuper, r.rolbypassrls
                FROM pg_roles r WHERE r.rolname=:role"""), {"role": role}).mappings().first()
            if not info:
                print(f"Target role {role!r} does not exist", file=sys.stderr)
                return 2
            if info["rolsuper"] or info["rolbypassrls"]:
                print("Refusing to grant sequence access to a superuser or BYPASSRLS role", file=sys.stderr)
                return 2
            sequence = info["seq"]
            if not sequence or not re.fullmatch(r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?[A-Za-z_][A-Za-z0-9_]*", sequence):
                print("Could not safely resolve telemetry.id sequence", file=sys.stderr)
                return 2
            # Sequence identifier originates from PostgreSQL catalog but still safely quote each component.
            quoted = ".".join('"' + part.replace('"', '""') + '"' for part in sequence.split("."))
            conn.exec_driver_sql(f"GRANT USAGE, SELECT ON SEQUENCE {quoted} TO \"{role}\"")
            # Verify the exact permissions without changing owner or global defaults.
            ok = conn.execute(text("SELECT has_sequence_privilege(:role, :seq, 'USAGE') AND has_sequence_privilege(:role, :seq, 'SELECT')"),
                              {"role": role, "seq": sequence}).scalar_one()
            if not ok:
                raise RuntimeError("Sequence permission verification failed")
        print(f"Verified USAGE, SELECT on {sequence} for {role}; no data was modified")
        return 0
    finally:
        engine.dispose()

if __name__ == "__main__":
    raise SystemExit(main())
