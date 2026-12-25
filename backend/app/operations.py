"""Factory operations journal. Shipment and stock deduction are one row."""
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Annotated, Literal, Union
from uuid import UUID

from fastapi import APIRouter, Depends
from pydantic import Field
from sqlalchemy import text

from .auth import UserContext, current_user
from .database import SessionLocal
from .mes import Strict, TR, check, permit, scope
from .purchasing import Code, Kg, Price, norm
from .stock import append, balances, cost, line, manager

router = APIRouter(prefix="/api/operations")
Name = Annotated[str, Field(min_length=1, max_length=120)]
Note = Annotated[str, Field(min_length=1, max_length=240)]


class Base(Strict):
    request_id: UUID


class Card(Base):
    action: Literal["customer", "employee"]
    code: Code
    name: Name
    detail: str = Field(default="", max_length=160)
    active: bool = True
    revision: int = Field(default=0, ge=0)


class Shift(Base):
    action: Literal["shift"]
    employee: Code
    shift: str = Field(min_length=1, max_length=40)
    day: date
    start: time
    end: time
    station: Name


class Cancel(Base):
    action: Literal["cancel"]
    assignment: UUID
    reason: Note


class Batch(Base):
    material: str = Field(min_length=1, max_length=180)
    lot: str = Field(min_length=1, max_length=60)


class Inspection(Batch):
    action: Literal["quality"]
    verdict: Literal["pass", "hold", "reject"]
    test: Name
    result: Note
    inspector: Name
    revision: int = Field(ge=0)


class Shipment(Batch):
    action: Literal["shipment"]
    customer: Code
    depot: str = Field(min_length=1, max_length=60)
    document: Code
    day: date
    kg: Kg
    price: Price
    revision: int = Field(ge=1)


class Maintenance(Base):
    action: Literal["maintenance"]
    document: Code
    station: Name
    day: date
    owner: Name
    note: Note


class Finish(Base):
    action: Literal["complete"]
    ticket: UUID
    result: Note


class Expense(Base):
    action: Literal["expense"]
    document: Code
    day: date
    category: Literal["Enerji", "İşçilik", "Nakliye", "Bakım", "Diğer"]
    amount: Decimal = Field(gt=0, max_digits=14, decimal_places=2)
    note: Note


Command = Annotated[Union[Card, Shift, Cancel, Inspection, Shipment, Expense, Maintenance, Finish], Field(discriminator="action")]


def interval(row):
    start, end = [datetime.combine(date.fromisoformat(row["day"]), time.fromisoformat(row[k]))
                  for k in ("start", "end")]
    return start, end if end > start else end + timedelta(days=1)


def state(rows):
    data = {k: {} for k in ("customer", "employee", "shift", "maintenance", "latest")}
    data.update(quality=[], shipment=[], expense=[], production=[])
    for at, ident, body in rows:
        if body["action"]=="finance":
            r=body["finance"]
            data["expense"].append(dict(id=str(ident),day=r["month"]+"-01",amount=r["cost"],
                category="İşçilik",note="Aylık toplam işveren maliyeti",document="BORDRO-"+r["month"],payroll=True))
            continue
        if body["action"] == "production":
            data["production"].append(dict(day=at.astimezone(TR).date().isoformat(),
                batch=body["batch"], shift=body["shift"], scrap=body["scrap"], loss=body["loss"],
                input_cost=str(-Decimal(body["lines"][0]["value"])),
                good=body["lines"][1]["kg"] if len(body["lines"]) > 1 else "0"))
            continue
        r = {**body["ops"], **body["summary"], "id":str(ident), "recorded":at.astimezone(TR).isoformat()}
        k = r["action"]
        if k in ("customer", "employee"):
            data[k][r["code"]] = r
        elif k in ("shift","maintenance"):
            data[k][r["id"]] = r
        elif k == "complete":
            data["maintenance"][r["ticket"]].update(result=r["result"],completed=r["recorded"])
        elif k == "cancel":
            data["shift"][r["assignment"]]["cancelled"] = r["reason"]
        else:
            data[k].append(r)
            if k == "quality":
                data["latest"][r["material"], r["lot"]] = r
    return data


def read(db, tenant, factory):
    return state(db.execute(text("""select recorded_at,request_id,body from mes_pilot.stock
        where tenant_id=:t and factory_id=:f and (body ? 'ops' or body->'finance' ? 'employee' or body->>'action'='production')
        order by recorded_at,request_id"""),dict(t=tenant,f=factory)))


def build(cmd, data, stock, now):
    r = cmd.model_dump(mode="json",exclude={"request_id"})
    summary = {}
    event = dict(action=cmd.action, ops=r, summary=summary, lines=[])
    if isinstance(cmd, Card):
        cards = data[cmd.action]
        prev = cards.get(cmd.code)
        check(cmd.revision == (prev["revision"] if prev else 0), "Kart değişti. Listeyi yenileyin.")
        check(not any(norm(c) == norm(cmd.code) and c != cmd.code for c in cards), "Kod zaten kayıtlı.")
        summary.update(revision=cmd.revision+1)
    elif isinstance(cmd, Shift):
        staff = data["employee"].get(cmd.employee)
        check(staff and staff["active"], "Aktif personel seçin.")
        check(all(x.tzinfo is None and not x.second and not x.microsecond for x in (cmd.start,cmd.end))
              and cmd.start != cmd.end and cmd.day < date.max, "Başlangıç ve bitiş saatlerini kontrol edin.",422)
        start, end = interval(r)
        for s in data["shift"].values():
            if s["employee"] == cmd.employee and not s.get("cancelled"):
                a,b = interval(s)
                check(end <= a or start >= b, "Personelin başka bir vardiyasıyla çakışıyor.")
        summary.update(name=staff["name"],minutes=int((end-start).total_seconds()/60))
    elif isinstance(cmd, Cancel):
        row = data["shift"].get(str(cmd.assignment))
        check(row and not row.get("cancelled"), "Vardiya bulunamadı veya zaten iptal edildi.")
    elif isinstance(cmd, Maintenance):
        check(not any(norm(e["document"])==norm(cmd.document) for e in data["maintenance"].values()),
              "Bakım numarası tekrarlandı.")
    elif isinstance(cmd, Finish):
        ticket = data["maintenance"].get(str(cmd.ticket))
        check(ticket and not ticket.get("completed"), "Bakım zaten kapalı veya bulunamadı.")
    elif isinstance(cmd, Expense):
        check(cmd.day <= now.date(), "İleri tarihli gider kaydedilemez.",422)
        check(not any(norm(e["document"])==norm(cmd.document) for e in data["expense"]), "Gider numarası tekrarlandı.")
    else:
        key = (cmd.material,cmd.lot)
        qa = data["latest"].get(key)
        check(cmd.revision == (qa["revision"] if qa else 0), "Kalite kararı değişti. Yenileyin.")
        if isinstance(cmd, Inspection):
            check(any(k[1:]==("finished",*key) for k in stock), "Mamul stokta bulunamadı.")
            summary.update(revision=cmd.revision+1,day=now.date().isoformat())
        else:
            check(qa and qa["verdict"]=="pass", "Sevk için uygun kalite kararı gerekli.")
            customer = data["customer"].get(cmd.customer)
            check(customer and customer["active"], "Aktif müşteri seçin.")
            check(date.fromisoformat(qa["day"]) <= cmd.day <= now.date(), "Sevk tarihini kontrol edin.",422)
            check(not any(norm(x["document"])==norm(cmd.document) and (x["material"],x["lot"])==key
                          for x in data["shipment"]), "Bu belge ve parti daha önce sevk edildi.")
            sku = (cmd.depot,"finished",*key)
            value = cost(stock,sku,cmd.kg)
            amount = cmd.kg*cmd.price
            summary.update(name=customer["name"],amount=str(amount),cost=str(value),
                           margin=str(amount-value),inspection=qa["id"])
            event["lines"] = [line(sku,-cmd.kg,-value)]
    return event


def report(data, start, end):
    totals = {}
    for kind, fields in (("shipment",["kg","amount","cost","margin"]),("expense",["amount"]),
                         ("production",["input_cost","good","scrap","loss"])):
        for field in fields:
            totals[kind+"_"+field] = sum((Decimal(r[field]) for r in data[kind]
                                          if start <= r["day"] <= end),Decimal(0))
    totals["contribution"] = totals["shipment_margin"]-totals["expense_amount"]-totals["production_loss"]
    return {k:str(v) for k,v in totals.items()}


@router.get("/{tenant}/{factory}")
def overview(tenant:str, factory:str, start:date, end:date, user:UserContext=Depends(current_user)):
    permit(user,tenant,factory)
    if not manager(user,tenant):
        return {"write":False}
    check(start <= end,"Tarih aralığını kontrol edin.",422)
    with SessionLocal() as db:
        scope(db,tenant,factory)
        d = read(db,tenant,factory)
        stock,_ = balances(db,tenant,factory)
        latest = d.pop("latest")
        items = []
        for (depot,kind,material,lot),(kg,value) in stock.items():
            if kind=="finished":
                q = latest.get((material,lot),{})
                items.append(dict(material=material,lot=lot,depot=depot,kg=str(kg),
                                  verdict=q.get("verdict","pending"),revision=q.get("revision",0)))
        if not (user.platform_admin or "tenant_admin" in user.tenant_roles.get(tenant,())):
            d["expense"]=[e for e in d["expense"] if not e.get("payroll")]
        totals = report(d,start.isoformat(),end.isoformat())
        for k in ("customer","employee","shift","maintenance"):
            d[k] = list(d[k].values())
        return dict(write=True,items=items,totals=totals,**d)


@router.post("/{tenant}/{factory}")
def save(tenant:str, factory:str, cmd:Command, user:UserContext=Depends(current_user)):
    permit(user,tenant,factory)
    check(manager(user,tenant),"Yönetici yetkisi gerekli.",403)
    params = dict(t=tenant,f=factory,id=cmd.request_id,actor=user.subject)
    with SessionLocal() as db:
        scope(db,tenant,factory,True)
        old = db.execute(text("""select actor,body from mes_pilot.stock
            where tenant_id=:t and factory_id=:f and request_id=:id"""),params).first()
        if old:
            check(old.actor==user.subject and old.body.get("ops")==cmd.model_dump(mode="json",exclude={"request_id"}),
                  "İşlem numarası kullanımda.")
            return {"duplicate":True}
        event = build(cmd,read(db,tenant,factory),balances(db,tenant,factory)[0],datetime.now(TR))
        append(db,params,event)
        db.commit()
        return {"duplicate":False}
