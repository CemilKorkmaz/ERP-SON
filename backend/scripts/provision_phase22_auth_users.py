"""Create controlled, email-confirmed synthetic Supabase Auth test users and DB profiles.

This uses the Supabase Auth Admin API (never SQL against auth.*) plus a separate fixture
DSN for the application profile/membership records. It does not send invite/confirmation
mail and does not test email delivery. Passwords/API secrets are never printed or persisted.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
REF = "dycumykhciwzplyiqftz"
ISSUED_REVISION = "91485b87d171"
USERS = (
    ("phase22-platform-admin@erp-son.example.com", "PHASE22_PLATFORM_ADMIN_PASSWORD", "Phase 2.2 Test Platform Administrator", "platform_admin"),
    ("phase22-tenant-a-admin@erp-son.example.com", "PHASE22_TENANT_A_ADMIN_PASSWORD", "Phase 2.2 Test Tenant A Administrator", "tenant_a_admin"),
    ("phase22-tenant-a-viewer@erp-son.example.com", "PHASE22_TENANT_A_VIEWER_PASSWORD", "Phase 2.2 Test Tenant A Viewer", "tenant_a_viewer"),
    ("phase22-tenant-b-admin@erp-son.example.com", "PHASE22_TENANT_B_ADMIN_PASSWORD", "Phase 2.2 Test Tenant B Administrator", "tenant_b_admin"),
    ("phase22-no-tenant@erp-son.example.com", "PHASE22_NO_TENANT_PASSWORD", "Phase 2.2 Test User Without Tenant", "no_tenant"),
)


def load_local_env() -> None:
    path = ROOT / ".env.cloud.local"
    if not path.is_file():
        raise RuntimeError("Missing ignored .env.cloud.local; no Auth request made.")
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if key and key.replace("_", "").isalnum() and key not in os.environ:
            os.environ[key] = value.strip()


def require_config() -> tuple[str, str, str]:
    load_local_env()
    expected_url = f"https://{REF}.supabase.co"
    if os.getenv("ERPSON_CLOUD_TEST_ENABLE") != "1" or os.getenv("ERPSON_SUPABASE_PROJECT_REF") != REF:
        raise RuntimeError(f"Explicit cloud-test opt-in and exact project ref {REF} are required.")
    if os.getenv("SUPABASE_URL", "").rstrip("/") != expected_url:
        raise RuntimeError("SUPABASE_URL does not match the authorized project.")
    key = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "")
    if not key:
        raise RuntimeError("SUPABASE_SERVICE_ROLE_KEY is unset in the local secret environment; no Auth request made.")
    for _email, password_name, _display, _role in USERS:
        password = os.getenv(password_name, "")
        if len(password) < 16:
            raise RuntimeError(f"{password_name} must be set to a unique random test password (16+ characters).")
    fixture_url = os.getenv("ERPSON_FIXTURE_DATABASE_URL", "")
    expected_host = os.getenv("ERPSON_EXPECTED_DB_HOST", "").strip()
    fixture_role = os.getenv("ERPSON_FIXTURE_DB_ROLE", "").strip()
    if not fixture_url or not expected_host or not fixture_role:
        raise RuntimeError("ERPSON_FIXTURE_DATABASE_URL, exact ERPSON_EXPECTED_DB_HOST and ERPSON_FIXTURE_DB_ROLE are required before Auth changes.")
    from sqlalchemy.engine import make_url
    parsed = make_url(fixture_url)
    query = dict(parsed.query)
    if not parsed.drivername.startswith("postgresql") or parsed.host != expected_host:
        raise RuntimeError("Fixture DSN must use PostgreSQL and match the exact expected project host.")
    ca_file = query.get("sslrootcert")
    if query.get("sslmode") != "verify-full" or not ca_file or not Path(str(ca_file)).is_file():
        raise RuntimeError("Fixture DSN must use sslmode=verify-full and an existing sslrootcert CA bundle.")
    return expected_url, key, fixture_url


def validate_fixture_db(fixture_db_url: str) -> None:
    """Read-only role/schema gate before any Auth Admin account creation request."""
    os.environ["DATABASE_URL"] = fixture_db_url
    from sqlalchemy import inspect, text
    from backend.app import models as _models
    from backend.app.database import Base, engine
    try:
        with engine.connect() as conn:
            revision, current_role, is_superuser = conn.execute(text("""
                SELECT (SELECT version_num FROM public.alembic_version LIMIT 1), current_user, r.rolsuper
                FROM pg_roles r WHERE r.rolname=current_user
            """)).one()
            visible = set(inspect(conn).get_table_names(schema="public"))
            missing = set(Base.metadata.tables) - visible
        if revision != ISSUED_REVISION:
            raise RuntimeError(f"Fixture DB revision is {revision}; expected {ISSUED_REVISION}.")
        if current_role != os.getenv("ERPSON_FIXTURE_DB_ROLE"):
            raise RuntimeError("Connected fixture role differs from ERPSON_FIXTURE_DB_ROLE.")
        if is_superuser:
            raise RuntimeError("Fixture role is a PostgreSQL superuser; refusing Auth/profile provisioning.")
        if missing:
            raise RuntimeError("Fixture DB is missing expected app tables; refusing Auth/profile provisioning.")
    finally:
        engine.dispose()


def fetch_users(client, base_url: str, headers: dict) -> list[dict]:
    users = []
    for page in range(1, 21):
        response = client.get(f"{base_url}/auth/v1/admin/users", params={"page": page, "per_page": 100}, headers=headers)
        if response.status_code >= 400:
            raise RuntimeError(f"Auth Admin user listing failed with HTTP {response.status_code}; response body redacted.")
        body = response.json()
        batch = body.get("users", []) if isinstance(body, dict) else []
        users.extend(batch)
        if len(batch) < 100:
            return users
    raise RuntimeError("Auth Admin user list exceeded the bounded 2,000-user scan; refusing ambiguous duplicate checks.")


def ensure_auth_users(base_url: str, key: str) -> dict[str, dict]:
    import httpx
    headers = {"apikey": key, "Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    result = {}
    try:
        with httpx.Client(timeout=15) as client:
            listed = fetch_users(client, base_url, headers)
            by_email = {str(user.get("email", "")).lower(): user for user in listed}
            for email, password_name, display_name, role in USERS:
                found = by_email.get(email.lower())
                if found:
                    metadata = found.get("user_metadata") or {}
                    if metadata.get("erp_synthetic_test") is not True or metadata.get("erp_test_role") != role:
                        raise RuntimeError(f"Refusing to reuse an Auth account without this script's synthetic marker: {email}")
                    if not (found.get("email_confirmed_at") or found.get("confirmed_at")):
                        raise RuntimeError(f"Refusing to silently modify an unconfirmed existing Auth account: {email}")
                    result[role] = found
                    continue
                response = client.post(f"{base_url}/auth/v1/admin/users", headers=headers, json={
                    "email": email,
                    "password": os.environ[password_name],
                    "email_confirm": True,
                    "user_metadata": {"display_name": display_name,
                        "erp_synthetic_test": True, "erp_test_role": role},
                })
                if response.status_code >= 400:
                    raise RuntimeError(f"Auth Admin user create failed for {email} with HTTP {response.status_code}; response body redacted.")
                body = response.json()
                user = body.get("user", body) if isinstance(body, dict) else {}
                if not user.get("id"):
                    raise RuntimeError(f"Auth Admin response omitted user ID for {email}; response body redacted.")
                result[role] = user
    except httpx.HTTPError as exc:
        raise RuntimeError(f"Supabase Auth Admin request failed ({type(exc).__name__}); credentials and response redacted.") from None
    return result


def link_profiles(users: dict[str, dict], fixture_db_url: str) -> None:
    if not fixture_db_url:
        raise RuntimeError("ERPSON_FIXTURE_DATABASE_URL missing; Auth users may exist but no app profile linking attempted.")
    os.environ["DATABASE_URL"] = fixture_db_url
    from sqlalchemy import select, text
    from backend.app.database import SessionLocal, engine
    from backend.app.models import FactoryAccess, Profile, Role, TenantMembership
    with engine.connect() as conn:
        version, current_role, is_superuser = conn.execute(text("""
            SELECT (SELECT version_num FROM public.alembic_version LIMIT 1), current_user, r.rolsuper
            FROM pg_roles r WHERE r.rolname=current_user
        """)).one()
        if version != ISSUED_REVISION:
            raise RuntimeError(f"Fixture DB revision {version} differs from required {ISSUED_REVISION}; no profile transaction committed.")
        if current_role != os.getenv("ERPSON_FIXTURE_DB_ROLE", ""):
            raise RuntimeError("Fixture DB role does not match ERPSON_FIXTURE_DB_ROLE.")
        if is_superuser:
            raise RuntimeError("Fixture role is a PostgreSQL superuser; refusing profile/membership writes.")
    with SessionLocal() as db:
        def one(role_code: str, tenant_id: str | None, factory_id: str | None, role_id_code: str | None,
                platform_admin: bool = False) -> None:
            auth_user = users[role_code]
            uid = str(auth_user["id"])
            email = auth_user.get("email")
            metadata = auth_user.get("user_metadata") or {}
            profile = db.get(Profile, uid)
            if profile is None:
                db.add(Profile(id=uid, email=email, display_name=metadata.get("display_name"),
                    is_active=True, is_platform_admin=platform_admin))
                db.flush()
            else:
                if profile.email and email and profile.email.lower() != email.lower():
                    raise RuntimeError("Existing profile email differs from synthetic Auth identity; transaction aborted.")
                profile.is_active = True
                profile.is_platform_admin = platform_admin
            if tenant_id is None:
                existing = db.scalars(select(TenantMembership).where(TenantMembership.user_id == uid)).all()
                if existing:
                    raise RuntimeError("No-tenant test identity already has memberships; refusing to remove/change them.")
                return
            role = db.scalar(select(Role).where(Role.tenant_id == tenant_id, Role.code == role_id_code))
            if role is None:
                raise RuntimeError(f"Missing fixture role {role_id_code}; run the idempotent fixture seed first.")
            membership = db.get(TenantMembership, (tenant_id, uid))
            if membership is None:
                db.add(TenantMembership(tenant_id=tenant_id, user_id=uid, role_id=role.id, status="active"))
            elif membership.role_id != role.id:
                raise RuntimeError("Existing synthetic membership role differs; transaction aborted.")
            access = db.get(FactoryAccess, (tenant_id, factory_id, uid))
            if access is None:
                db.add(FactoryAccess(tenant_id=tenant_id, factory_id=factory_id, user_id=uid, role_id=role.id))
            elif access.role_id != role.id:
                raise RuntimeError("Existing synthetic factory access differs; transaction aborted.")

        one("platform_admin", None, None, None, platform_admin=True)
        one("tenant_a_admin", "phase22-int-tenant-a", "phase22-int-factory-a", "tenant_admin")
        one("tenant_a_viewer", "phase22-int-tenant-a", "phase22-int-factory-a", "viewer")
        one("tenant_b_admin", "phase22-int-tenant-b", "phase22-int-factory-b", "tenant_admin")
        one("no_tenant", None, None, None)
        db.commit()
    engine.dispose()


def main() -> int:
    try:
        base_url, key, fixture_db_url = require_config()
        validate_fixture_db(fixture_db_url)
        users = ensure_auth_users(base_url, key)
        link_profiles(users, fixture_db_url)
        print(json.dumps({"ok": True, "project_ref": REF, "synthetic_users": [
            {"role": role, "email": user.get("email"), "auth_user_id": user.get("id")}
            for role, user in users.items()], "email_confirmed_by_admin": True,
            "email_delivery_tested": False, "passwords_or_tokens_printed": False}, indent=2))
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
        print(f"Synthetic Auth setup stopped safely: {detail}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
