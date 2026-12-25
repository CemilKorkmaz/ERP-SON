"""Purchasing journal. Only accepted deliveries carry a positive stock line."""
from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, Literal, Union
from uuid import UUID

from fastapi import APIRouter, Depends
from pydantic import Field
from sqlalchemy import text

from .auth import UserContext, current_user
from .database import SessionLocal
from .mes import TR, Strict, check, permit, scope
from .stock import append, line, manager

router = APIRouter(prefix="/api/purchases")
Code = Annotated[str, Field(min_length=1, max_length=48)]
Kg = Annotated[Decimal, Field(gt=0, max_digits=12, decimal_places=3)]
Price = Annotated[Decimal, Field(gt=0, max_digits=12, decimal_places=4)]


class Base(Strict):
    request_id: UUID


class Supplier(Base):
    action: Literal["supplier"]
    code: Code
    name: str = Field(min_length=1, max_length=120)
    contact: str = Field(default="", max_length=100)
    phone: str = Field(default="", max_length=40)
    email: str = Field(default="", max_length=160)
    revision: int = Field(default=0, ge=0)
    active: bool = True


class Order(Base):
    action: Literal["order"]
    supplier: Code
    number: Code
    material: str = Field(min_length=1, max_length=80)
    kg: Kg
    price: Price
    ordered: date
    due: date
    note: str = Field(default="", max_length=160)


class Receipt(Base):
    action: Literal["delivery"]
    number: Code
    document: Code
    lot: str = Field(min_length=1, max_length=60)
    depot: str = Field(min_length=1, max_length=60)
    kg: Kg
    price: Price
    received: date
    revision: int = Field(ge=1)


class Close(Base):
    action: Literal["close"]
    number: Code
    revision: int = Field(ge=1)
    reason: str = Field(min_length=1, max_length=160)


Command = Annotated[Union[Supplier, Order, Receipt, Close], Field(discriminator="action")]


def norm(s):
    return " ".join(s.split()).casefold()


def snapshot(events):
    suppliers, orders, receipts = {}, {}, []
    for e in events:
        c = e["purchase"]
        action = c["action"]
        if action == "supplier":
            key = norm(c["code"])
            code = suppliers.get(key, c)["code"]
            suppliers[key] = {**c, "code": code, "revision": c["revision"] + 1}
        elif action == "order":
            orders[norm(c["number"])] = {**c, "supplier": suppliers[norm(c["supplier"])]["code"], "supplier_name": e["supplier_name"],
                "revision": 1, "delivered": Decimal(0), "total": Decimal(0), "closed": False}
        else:
            o = orders[norm(c["number"])]
            o["revision"] += 1
            if action == "close":
                o.update(closed=True, reason=c["reason"])
            else:
                amount = Decimal(c["kg"])*Decimal(c["price"])
                o["delivered"] += Decimal(c["kg"])
                o["total"] += amount
                receipts.append({**c, "number": o["number"], "supplier": o["supplier"], "supplier_name": o["supplier_name"],
                                 "material": o["material"], "amount": str(amount), "quoted": o["price"]})
    for o in orders.values():
        remaining = Decimal(o["kg"]) - o["delivered"]
        o.update(remaining=str(remaining), delivered=str(o["delivered"]), total=str(o["total"]),
                 status=("closed" if o["closed"] else "done" if not remaining else
                         "partial" if o["delivered"] != 0 else "open"))
    return suppliers, orders, receipts


def build(cmd, suppliers, orders, receipts, depots):
    event = dict(action=cmd.action, lines=[], purchase=cmd.model_dump(mode="json",exclude={"request_id"}))
    if isinstance(cmd, Supplier):
        previous = suppliers.get(norm(cmd.code))
        check(cmd.revision == (previous["revision"] if previous else 0),
              "Bu kod kayıtlı veya kart değişti. Listeyi yenileyin.")
        check(not any(norm(s["name"]) == norm(cmd.name) and norm(s["code"]) != norm(cmd.code)
                      for s in suppliers.values()), "Bu firma adı zaten kayıtlı.")
        return event
    o = orders.get(norm(cmd.number))
    today = datetime.now(TR).date()
    if isinstance(cmd, Order):
        check(not o, "Sipariş numarası zaten kayıtlı.")
        supplier = suppliers.get(norm(cmd.supplier))
        check(supplier and supplier["active"], "Aktif bir tedarikçi seçin.", 422)
        check(cmd.ordered <= today and cmd.due >= cmd.ordered, "Sipariş ve teslim tarihlerini kontrol edin.", 422)
        event["supplier_name"] = supplier["name"]
        return event
    check(o and o["status"] in ("open","partial") and cmd.revision == o["revision"],
          "Sipariş kapandı veya değişti. Listeyi yenileyin.")
    if isinstance(cmd, Close):
        return event
    check(cmd.received <= today and cmd.received >= date.fromisoformat(o["ordered"]),
          "Teslim tarihi sipariş tarihi ile bugün arasında olmalı.", 422)
    check(cmd.depot in depots, "Depo bulunamadı.", 422)
    check(cmd.kg <= Decimal(o["remaining"]), "Kalan sipariş miktarı aşılamaz.")
    check(not any(norm(r["number"]) == norm(cmd.number) and norm(r["document"]) == norm(cmd.document)
                  and norm(r["lot"]) == norm(cmd.lot) for r in receipts),
          "Bu sipariş, belge ve lot için teslimat daha önce kaydedildi.")
    event.update(number=o["number"],supplier_name=o["supplier_name"],
                 lines=[line((cmd.depot,"raw",o["material"],cmd.lot),cmd.kg,cmd.kg*cmd.price)])
    return event


def read(db, tenant, factory):
    rows = db.scalars(text("""select body from mes_pilot.stock where tenant_id=:t and factory_id=:f
        and (body ? 'purchase' or body->>'action'='warehouse') order by recorded_at,request_id"""),
        dict(t=tenant,f=factory)).all()
    depots = ["Hammadde","Mamul"] + [r["depot"] for r in rows if r["action"]=="warehouse"]
    return (*snapshot(r for r in rows if "purchase" in r), depots)


@router.get("/{tenant}/{factory}")
def purchases(tenant:str, factory:str, user:UserContext=Depends(current_user)):
    permit(user,tenant,factory)
    if not manager(user,tenant):
        return {"write":False}
    with SessionLocal() as db:
        scope(db,tenant,factory)
        suppliers, orders, receipts, depots = read(db,tenant,factory)
        return dict(write=True, suppliers=list(suppliers.values()), orders=list(orders.values())[::-1],
                    receipts=sorted(reversed(receipts), key=lambda r:r["received"],reverse=True), depots=depots)


@router.post("/{tenant}/{factory}")
def save(tenant:str, factory:str, cmd:Command, user:UserContext=Depends(current_user)):
    permit(user,tenant,factory)
    check(manager(user,tenant),"Satın alma yetkisi gerekli.",403)
    params = dict(t=tenant,f=factory,id=cmd.request_id,actor=user.subject)
    with SessionLocal() as db:
        scope(db,tenant,factory,True)
        old = db.execute(text("""select actor,body from mes_pilot.stock
            where tenant_id=:t and factory_id=:f and request_id=:id"""), params).first()
        if old:
            check(old.actor == user.subject and old.body.get("purchase") ==
                  cmd.model_dump(mode="json",exclude={"request_id"}),"İşlem numarası daha önce kullanılmış.")
            return {"duplicate": True}
        event = build(cmd,*read(db,tenant,factory))
        append(db,params,event)
        db.commit()
        return {"duplicate":False}
