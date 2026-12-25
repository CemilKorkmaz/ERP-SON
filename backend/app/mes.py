"""Manual production ledger. Each command appends a revision, never a PLC command."""
import json
from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, AwareDatetime
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from .auth import UserContext, current_user
from .database import SessionLocal
from .models import Factory, Machine

router = APIRouter(prefix="/api/mes")
TR = ZoneInfo("Europe/Istanbul")


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Plan(Strict):
    machine: str = Field(min_length=1, max_length=36)
    product: str = Field(min_length=1, max_length=100)
    alloy: str = Field(max_length=60, default="")
    target: Decimal = Field(gt=0, max_digits=12, decimal_places=3)
    start: AwareDatetime
    end: AwareDatetime
    shift: str = Field(min_length=1, max_length=40)


class Entry(Strict):
    depot: str = Field(default="Hammadde",min_length=1,max_length=60)
    destination: str = Field(default="Mamul",min_length=1,max_length=60)
    shift: str = Field(min_length=1, max_length=40)
    material: str = Field(min_length=1, max_length=80)
    lot: str = Field(min_length=1, max_length=60)
    input: Decimal = Field(gt=0, max_digits=12, decimal_places=3)
    good: Decimal = Field(ge=0, max_digits=12, decimal_places=3)
    scrap: Decimal = Field(ge=0, max_digits=12, decimal_places=3)
    reason: str = Field(default="", max_length=160)


class Command(Strict):
    request_id: UUID
    number: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_./-]{0,39}$")
    revision: int = Field(ge=0, le=2147483646)
    action: Literal["plan", "start", "pause", "resume", "entry", "finish", "cancel"]
    plan: Plan | None = None
    entry: Entry | None = None


def check(condition, message, status=409):
    if not condition:
        raise HTTPException(status, message)


def permit(user, tenant, factory):
    check(user.can_access_factory(tenant, factory), "Fabrika erişimi yok.", 403)
    return user.can(tenant, "production:manage")


def scope(db, tenant, factory, writing=False):
    db.execute(text("select set_config('mes.tenant',:t,true), set_config('mes.factory',:f,true)"),
               {"t": tenant, "f": factory})
    if writing:
        locked = db.scalar(text("select pg_try_advisory_xact_lock(hashtextextended(:scope, 0))"),
                           {"scope": "mes:"+tenant+":"+factory})
        check(locked, "Başka bir kayıt işleniyor. Tekrar deneyin.")
    check(db.scalar(select(Factory.id).where(Factory.tenant_id == tenant,
          Factory.id == factory, Factory.is_active.is_(True))), "Aktif fabrika bulunamadı.", 404)


def ledger(db, tenant, factory):
    rows = db.execute(text("""select number,revision,body,recorded_at from mes_pilot.orders
        where tenant_id=:t and factory_id=:f order by number,revision"""),
        {"t": tenant, "f": factory}).mappings()
    orders = {}
    for row in rows:
        data = row["body"]
        item = orders.setdefault(row["number"], {"number": row["number"], "entries": [], "history": []})
        action = data["action"]
        stamp = row["recorded_at"].astimezone(TR).isoformat()
        item.update(status=data["status"], revision=row["revision"])
        if action == "plan":
            item.update(data["plan"])
        if action == "entry":
            item["entries"].append({**data["entry"], "at": stamp})
        if action == "cancel" and data.get("archived") is True and not item["entries"]:
            item["archived"] = True
        item["history"].append({"at": stamp, "action": action})
    return orders


def transition(cmd, orders, machines):
    old = orders.get(cmd.number)
    check(cmd.revision == (old["revision"] if old else 0), "Emir numarası mevcut veya kayıt değişti. Yenileyin.")
    state = old["status"] if old else "new"
    allowed = {"plan": ("new", "planned"), "start": ("planned",), "entry": ("running",),
               "pause": ("running",), "resume": ("paused",), "finish": ("running", "paused"),
               "cancel": ("planned",)}
    action = cmd.action
    check(state in allowed[action], "İş emrinin durumu bu işleme uygun değil.")
    check((action == "plan") == bool(cmd.plan) and (action == "entry") == bool(cmd.entry),
          "İşlem alanlarını kontrol edin.", 422)
    machine = cmd.plan.machine if cmd.plan else old["machine"]
    check(machine in machines, "Bu fırın bu fabrikada kullanılamaz.", 403)
    others = [o for o in orders.values() if o["machine"] == machine and o["number"] != cmd.number]
    if cmd.plan:
        p = cmd.plan
        check(p.start < p.end, "Bitiş başlangıçtan sonra olmalı.", 422)
        for o in others:
            if o["status"] not in ("finished", "cancelled"):
                check(p.end <= datetime.fromisoformat(o["start"]) or p.start >= datetime.fromisoformat(o["end"]),
                      "Fırında bu saatlere ait başka bir iş emri var.")
    if action in ("start", "resume"):
        check(not any(o["status"] in ("running", "paused") for o in others),
              "Bu fırında açık bir üretim var.")
    if cmd.entry:
        e = cmd.entry
        check(e.good + e.scrap == e.input, "Ürün ve fire toplamı hammadde miktarına eşit olmalı.", 422)
        check(not e.scrap or e.reason, "Fire nedeni girin.", 422)
    if action == "finish":
        check(old["entries"], "Önce üretim miktarı kaydedin.")
    next_state = {"plan":"planned", "start":"running", "pause":"paused", "resume":"running",
                  "entry":"running", "finish":"finished", "cancel":"cancelled"}[action]
    return machine, {**cmd.model_dump(mode="json", exclude={"request_id"}), "status": next_state}


@router.get("/{tenant}/{factory}")
def list_orders(tenant: str, factory: str, user: UserContext = Depends(current_user)):
    can_write = permit(user, tenant, factory)
    with SessionLocal() as db:
        scope(db, tenant, factory)
        return {"write": can_write, "orders": [o for o in ledger(db, tenant, factory).values() if not o.get("archived")]}


@router.post("/{tenant}/{factory}")
def record(tenant: str, factory: str, cmd: Command, user: UserContext = Depends(current_user)):
    from .main import _display_sample
    check(permit(user, tenant, factory), "Üretim yazma yetkisi yok.", 403)
    cmd.number = cmd.number.upper()
    params = dict(t=tenant, f=factory, id=cmd.request_id, n=cmd.number, actor=user.subject, rev=cmd.revision+1)
    with SessionLocal() as db:
        scope(db, tenant, factory, True)
        previous = db.execute(text("""select body,actor from mes_pilot.orders where
            tenant_id=:t and factory_id=:f and request_id=:id"""), params).first()
        if previous:
            check(previous.actor == user.subject and
                  cmd.model_dump(mode="json", exclude={"request_id"}) ==
                  {k:v for k,v in previous.body.items() if k!="status"}, "Bu işlem kimliği kullanılmış.")
            return {"saved": True, "duplicate": True}
        machines = {mid for mid in db.scalars(select(Machine.id).where(Machine.tenant_id==tenant,
                    Machine.factory_id==factory, Machine.is_active.is_(True)))
                    if _display_sample(dict(tenant_id=tenant, factory_id=factory, machine_id=mid))}
        orders = ledger(db, tenant, factory)
        machine, event = transition(cmd, orders, machines)
        try:
            db.execute(text("""insert into mes_pilot.orders
                (tenant_id,factory_id,machine_id,number,revision,request_id,actor,body)
                values (:t,:f,:m,:n,:rev,:id,:actor,cast(:body as jsonb))"""),
                {**params, "m":machine, "body":json.dumps(event)})
            if cmd.entry:
                from .stock import append, balances, production
                movement = production(*balances(db, tenant, factory), cmd, orders[cmd.number])
                append(db, params, movement)
            db.commit()
        except IntegrityError:
            db.rollback()
            raise HTTPException(409,"Emir güncellendi. Yenileyin.") from None
        return {"saved": True, "duplicate": False}
