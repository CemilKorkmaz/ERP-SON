"""Access proposals must never mutate live memberships or reveal another company."""
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from backend.app import management as m
from backend.app.database import Base


def test_pilot_directory(monkeypatch):
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    sessions = sessionmaker(engine)
    monkeypatch.setattr(m, "SessionLocal", sessions)
    with sessions.begin() as db:
        for tenant in ("A", "B"):
            db.add(m.Tenant(id=tenant, name=tenant, slug=tenant))
            db.add(m.Factory(id=tenant, tenant_id=tenant, name=tenant))
            for code in ("tenant_admin", "viewer", "operator"):
                key = tenant + code
                db.add(m.Role(id=key, tenant_id=tenant, code=code, name=code))
                db.add(m.Profile(id=key, display_name=key))
                db.add(m.TenantMembership(tenant_id=tenant, role_id=key, user_id=key))
    app = FastAPI()
    app.include_router(m.router)
    client = TestClient(app)
    def login(role):
        app.dependency_overrides[m.current_user] = lambda: m.UserContext("A"+role, None, {"A": frozenset([role])})
    login("viewer")
    url = "/api/management/A"
    response = client.get(url).json()
    assert [p["id"] for p in response["people"]] == ["Aviewer"]
    assert not response["factories"] and not response["roles"]
    assert client.get("/api/management/B").status_code == 403
    proposal = {"member": "Aviewer", "factories": ["A"], "role": "operator"}
    def submit(**changes):
        return client.post(url+"/draft", json={**proposal, **changes}).status_code
    assert submit() == 403
    login("tenant_admin")
    assert len(client.get(url).json()["people"]) == 3
    assert client.get("/api/management/B").status_code == 403
    assert submit(member="Bviewer") == submit(member="Atenant_admin") == 403
    assert submit(factories=["B"]) == 422
    assert submit(role="tenant_admin") == 403
    assert submit() == 201
    row = next(p for p in client.get(url).json()["people"] if p["id"] == "Aviewer")
    assert row["draft"]["role"] == "operator" and row["role"] == "viewer"
    assert not row["factories"]
    login("viewer")
    assert not client.get(url).json()["people"][0]["draft"]
    with sessions() as db:
        assert len(db.scalars(select(m.AuditLog)).all()) == 1
