"""Management read model and non-executing access proposals for the pilot."""
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select

from .auth import UserContext, current_user
from .database import SessionLocal
from .models import AuditLog, Factory, FactoryAccess, Profile, Role, Tenant, TenantMembership

router = APIRouter()
PROPOSAL = "access.proposal"
BROAD = {"owner", "tenant_admin", "company_admin"}
STAFF = {"viewer", "operator", "maintenance", "automation_engineer", "factory_manager", "production_manager"}


def _scope(user, tenant):
    if not user.can_access_tenant(tenant):
        raise HTTPException(403, "Outside company")
    return user.platform_admin or "tenant_admin" in user.tenant_roles.get(tenant, ())


@router.get("/api/management/{tenant}")
def directory(tenant: str, user: UserContext = Depends(current_user)):
    admin = _scope(user, tenant)
    with SessionLocal() as db:
        company = db.get(Tenant, tenant)
        if not company or not company.is_active:
            raise HTTPException(404, "Inactive company")
        members = (select(Profile, TenantMembership, Role.code)
                   .join_from(Profile, TenantMembership, Profile.id == TenantMembership.user_id)
                   .join(Role, Role.id == TenantMembership.role_id)
                   .where(TenantMembership.tenant_id == tenant, Role.tenant_id == tenant)
                   .order_by(Profile.display_name))
        access = select(FactoryAccess).where(FactoryAccess.tenant_id == tenant)
        if not admin:
            members = members.where(Profile.id == user.subject)
            access = access.where(FactoryAccess.user_id == user.subject)
        factories = [{"id": f.id, "name": f.name, "active": f.is_active}
                     for f in db.scalars(select(Factory).where(Factory.tenant_id == tenant).order_by(Factory.name))
                     if user.can_access_factory(tenant, f.id)]
        ids = {f["id"] for f in factories}
        grants = {}
        for item in db.scalars(access):
            if item.factory_id in ids:
                grants.setdefault(item.user_id, []).append(item.factory_id)
        proposals = {}
        if admin:
            query = select(AuditLog).where(AuditLog.tenant_id == tenant, AuditLog.action == PROPOSAL,
                                           AuditLog.user_id == user.subject).order_by(AuditLog.occurred_at.desc())
            for entry in db.scalars(query):
                proposals.setdefault(entry.resource_id, entry.details_json)
        people = []
        for profile, membership, code in db.execute(members):
            active = profile.is_active and membership.status == "active"
            broad = code in BROAD or profile.is_platform_admin
            people.append(dict(id=profile.id, name=profile.display_name, email=profile.email, role=code,
                               status=membership.status if profile.is_active else "inactive",
                               factories=(sorted(ids) if broad else grants.get(profile.id, [])) if active else [],
                               editable=admin and active and not broad and code in STAFF and profile.id != user.subject,
                               draft=proposals.get(profile.id)))
        roles = sorted(r for r in db.scalars(select(Role.code).where(Role.tenant_id == tenant)) if r in STAFF)
        return dict(admin=admin, me=user.subject, company=company.name, factories=factories,
                    people=people, roles=roles if admin else [])


class Proposal(BaseModel):
    model_config = ConfigDict(extra="forbid")
    member: str = Field(min_length=1, max_length=36)
    role: str = Field(min_length=1, max_length=80)
    factories: list[str] = Field(max_length=100)


@router.post("/api/management/{tenant}/draft", status_code=201)
def propose(tenant: str, body: Proposal, user: UserContext = Depends(current_user)):
    if not _scope(user, tenant) or body.member == user.subject or body.role not in STAFF:
        raise HTTPException(403, "Proposal not permitted")
    with SessionLocal() as db:
        company = db.get(Tenant, tenant)
        target = db.get(TenantMembership, (tenant, body.member))
        profile = db.get(Profile, body.member) if target else None
        if not (company and company.is_active and profile and profile.is_active and not profile.is_platform_admin
                and target.status == "active" and db.get(Role, target.role_id).code in STAFF):
            raise HTTPException(403, "Member unavailable")
        if not db.scalar(select(Role.id).where(Role.tenant_id == tenant, Role.code == body.role)):
            raise HTTPException(422, "Invalid role")
        requested = set(body.factories)
        available = set(db.scalars(select(Factory.id).where(Factory.tenant_id == tenant, Factory.is_active.is_(True))))
        if not requested <= available or len(requested) != len(body.factories):
            raise HTTPException(422, "Invalid factory selection")
        proposal = dict(role=body.role, factories=sorted(requested))
        db.add(AuditLog(tenant_id=tenant, user_id=user.subject, action=PROPOSAL, resource_type="membership",
                        resource_id=body.member, details_json=proposal))
        db.commit()
        return proposal
