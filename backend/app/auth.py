"""Supabase JWT verification via the project's asymmetric JWKS and server-side access scopes."""
from __future__ import annotations
import asyncio, os, time
from dataclasses import dataclass, field
from typing import Any
import httpx, jwt
from fastapi import Header, HTTPException, WebSocket
from sqlalchemy import select
from .database import SessionLocal
from .models import Factory, FactoryAccess, Profile, Role, Tenant, TenantMembership

@dataclass(frozen=True)
class UserContext:
    subject: str
    email: str | None
    tenant_roles: dict[str, frozenset[str]]
    factory_ids: dict[str, frozenset[str]] = field(default_factory=dict)
    platform_admin: bool = False
    assurance_level: str = "aal1"
    pending_tenants: frozenset[str] = frozenset()
    @property
    def tenant_ids(self) -> set[str]: return set(self.tenant_roles)
    def can_access_tenant(self, tenant_id: str) -> bool:
        return self.platform_admin or tenant_id in self.tenant_roles
    def can_access_factory(self, tenant_id: str, factory_id: str) -> bool:
        if not self.can_access_tenant(tenant_id): return False
        roles = self.tenant_roles.get(tenant_id, frozenset())
        return self.platform_admin or bool(roles & {"tenant_admin", "owner", "company_admin"}) or factory_id in self.factory_ids.get(tenant_id, frozenset())
    def can(self, tenant_id: str, permission: str) -> bool:
        if not self.can_access_tenant(tenant_id): return False
        if self.platform_admin: return True
        role_permissions = {
            "tenant_admin": {"tenant:manage", "factory:manage", "machine:manage", "user:invite", "alarm:ack", "production:manage", "maintenance:manage"},
            "owner": {"factory:read", "machine:read", "alarm:read", "energy:read", "reports:read"},
            "factory_manager": {"factory:read", "machine:read", "machine:manage", "production:manage", "maintenance:manage", "alarm:ack"},
            "production_manager": {"factory:read", "machine:read", "production:manage", "alarm:read"},
            "automation_engineer": {"factory:read", "machine:read", "machine:manage", "alarm:read", "alarm:ack"},
            "maintenance": {"factory:read", "machine:read", "maintenance:manage", "alarm:read"},
            "operator": {"factory:read", "machine:read", "production:manage", "alarm:read", "alarm:ack"},
            "viewer": {"factory:read", "machine:read", "alarm:read", "energy:read", "reports:read"},
        }
        granted=set()
        for role in self.tenant_roles.get(tenant_id, ()):
            granted |= role_permissions.get(role, set())
        if permission.endswith(":read"):
            granted |= {p.replace(":manage", ":read") for p in granted if p.endswith(":manage")}
        return permission in granted

LOCAL_DEMO_USERS = {
    os.getenv("DEMO_VIEWER_TOKEN", "demo-viewer-token"): ("demo-user-viewer", "demo-tenant", "viewer", "demo-factory"),
    os.getenv("DEMO_OPERATOR_TOKEN", "demo-operator-token"): ("demo-user-operator", "demo-tenant", "operator", "demo-factory"),
    os.getenv("DEMO_ADMIN_TOKEN", "demo-admin-token"): ("demo-user-admin", "demo-tenant", "tenant_admin", "demo-factory"),
    os.getenv("DEMO_OTHER_VIEWER_TOKEN", "demo-other-viewer-token"): ("other-demo-user", "other-demo-tenant", "viewer", "other-demo-factory"),
}

class SupabaseJWKS:
    def __init__(self) -> None:
        self._keys: dict[str, Any] = {}
        self._expires = 0.0
        self._lock = asyncio.Lock()
    @property
    def issuer(self) -> str:
        configured = os.getenv("SUPABASE_JWT_ISSUER")
        if configured: return configured.rstrip("/")
        url = os.getenv("SUPABASE_URL", "").rstrip("/")
        if not url: raise RuntimeError("SUPABASE_URL or SUPABASE_JWT_ISSUER is required in cloud mode")
        return url + "/auth/v1"
    async def key_for(self, kid: str) -> Any:
        async with self._lock:
            if time.monotonic() >= self._expires or kid not in self._keys:
                url = self.issuer + "/.well-known/jwks.json"
                try:
                    async with httpx.AsyncClient(timeout=5) as client:
                        response = await client.get(url); response.raise_for_status(); jwks = response.json()
                except Exception as exc:
                    raise HTTPException(503, "Supabase JWKS service unavailable") from exc
                if not isinstance(jwks.get("keys"), list): raise HTTPException(503, "Supabase JWKS response malformed")
                self._keys = {item["kid"]: jwt.PyJWK.from_dict(item).key for item in jwks["keys"] if item.get("kid") and item.get("kty") in {"EC", "RSA"}}
                self._expires = time.monotonic() + 900
            if kid not in self._keys: raise HTTPException(401, "JWT signing key is not trusted")
            return self._keys[kid]

jwks = SupabaseJWKS()

async def _cloud_context(token: str) -> UserContext:
    try:
        header = jwt.get_unverified_header(token)
        alg = header.get("alg")
        if alg not in {"ES256", "RS256"} or not header.get("kid"): raise HTTPException(401, "Only asymmetric Supabase JWTs are accepted")
        key = await jwks.key_for(header["kid"])
        issuer = jwks.issuer
        audience = os.getenv("SUPABASE_JWT_AUDIENCE", "authenticated")
        claims = jwt.decode(token, key, algorithms=[alg], issuer=issuer, audience=audience,
                            options={"require": ["exp", "iat", "sub", "iss", "aud"]})
    except HTTPException: raise
    except jwt.ExpiredSignatureError as exc: raise HTTPException(401, "Session expired") from exc
    except jwt.InvalidTokenError as exc: raise HTTPException(401, "Invalid Supabase access token") from exc
    except Exception as exc: raise HTTPException(401, "Invalid Supabase access token") from exc
    subject = claims.get("sub")
    if not isinstance(subject, str): raise HTTPException(401, "JWT subject missing")
    def load_memberships() -> UserContext:
        with SessionLocal() as db:
            profile = db.get(Profile, subject)
            if not profile or not profile.is_active: raise HTTPException(403, "Profile is not provisioned or is inactive")
            rows = db.execute(select(TenantMembership.tenant_id, Role.code, TenantMembership.status, Tenant.is_active)
                .join(Role, Role.id == TenantMembership.role_id)
                .join(Tenant, Tenant.id == TenantMembership.tenant_id)
                .where(TenantMembership.user_id == subject)).all()
            roles: dict[str, set[str]] = {}
            pending: set[str] = set()
            for tenant_id, code, status, active in rows:
                if not active: continue
                if status == "active": roles.setdefault(tenant_id, set()).add(code)
                elif status == "invited": pending.add(tenant_id)
            access_rows = db.execute(select(FactoryAccess.tenant_id, FactoryAccess.factory_id)
                .where(FactoryAccess.user_id == subject)).all()
            allowed: dict[str, set[str]] = {}
            for tenant_id, factory_id in access_rows: allowed.setdefault(tenant_id, set()).add(factory_id)
            return UserContext(subject, claims.get("email"), {k: frozenset(v) for k,v in roles.items()},
                               {k: frozenset(v) for k,v in allowed.items()}, profile.is_platform_admin,
                               str(claims.get("aal", "aal1")), frozenset(pending))
    context = await asyncio.to_thread(load_memberships)
    if not context.platform_admin and not context.tenant_roles and not context.pending_tenants:
        raise HTTPException(403, "No active or pending tenant membership")
    return context

async def user_from_token(token: str) -> UserContext:
    if os.getenv("APP_ENV", "local").lower() in {"local", "test", "demo"}:
        row = LOCAL_DEMO_USERS.get(token)
        if not row: raise HTTPException(401, "Invalid local demo session")
        subject, tenant_id, role, factory_id = row
        return UserContext(subject, None, {tenant_id: frozenset({role})}, {tenant_id: frozenset({factory_id})})
    return await _cloud_context(token)

async def current_user(authorization: str | None = Header(default=None)) -> UserContext:
    token = authorization.removeprefix("Bearer ") if authorization else ""
    if not token: raise HTTPException(401, "Bearer access token required")
    return await user_from_token(token)

async def websocket_user(ws: WebSocket, token: str) -> UserContext:
    if not token: raise HTTPException(401, "Access token required")
    return await user_from_token(token)
