"""Simulation only. No fiscal gateway, signing, bank or mail integration."""
from datetime import datetime
from decimal import Decimal as D, ROUND_HALF_UP
from typing import Annotated, Literal, Union
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import Field
from sqlalchemy import text

from .auth import UserContext, current_user
from .database import SessionLocal
from .mes import TR, Strict, check, permit, scope
from .stock import append
from .operations import read

router = APIRouter(prefix="/api/finance")
PERIOD = r"^2026-(0[1-9]|1[012])$"
MIN = D("33030")
CAP = D("297270")
ZERO = D(0)


class Base(Strict):
    request_id: UUID
    month: str = Field(pattern=PERIOD)


class Payroll(Base):
    action: Literal["payroll"]
    employee: str = Field(min_length=1,max_length=48)
    gross: D = Field(ge=MIN,max_digits=12,decimal_places=2)
    prior: D = Field(ge=0,max_digits=14,decimal_places=2)


class Invoice(Base):
    action: Literal["invoice"]
    source: UUID
    vat: Literal[1,10,20]


Command = Annotated[Union[Payroll,Invoice],Field(discriminator="action")]


def money(n):
    return D(n).quantize(D(".01"),ROUND_HALF_UP)


def tariff(base):
    # 2026 GVK 103 wage brackets, including the wage-specific third threshold.
    due = ZERO
    for lower,rate in [(0,15),(190000,5),(400000,7),(1500000,8),(5300000,5)]:
        due += max(ZERO,base-lower)*rate/100
    return money(due)


def payslip(gross,prior,month):
    insured = min(gross,CAP)
    sgk,unemployment = money(insured*D(".14")),money(insured*D(".01"))
    base = gross-sgk-unemployment
    floor = MIN*D(".85")
    exemption = tariff(month*floor)-tariff((month-1)*floor)
    tax = max(ZERO,tariff(prior+base)-tariff(prior)-exemption)
    stamp = money((gross-MIN)*D(".00759"))
    employer = money(insured*D(".2175"))+money(insured*D(".02"))
    return {k:str(money(v)) for k,v in dict(gross=gross,prior=prior,base=base,cumulative=prior+base,
        sgk=sgk,unemployment=unemployment,tax=tax,stamp=stamp,employer=employer,
        net=base-tax-stamp,cost=gross+employer).items()}


def calculate(cmd,staff,sources,records):
    if isinstance(cmd,Payroll):
        person = staff.get(cmd.employee)
        check(person and person["active"],"Aktif personel seçin.")
        history = [x for x in records if x.get("employee")==cmd.employee]
        month = int(cmd.month[-2:])
        if history:
            last = max(history,key=lambda x:x["month"])
            check(int(last["month"][-2:])+1==month,"Bordro mevcut veya sıra hatalı. Sonraki ayı seçin.")
            check(cmd.prior==D(last["cumulative"]),"Önceki matrah değişti. Yenileyin.")
        check(month!=1 or not cmd.prior,"Ocak açılış matrahı sıfır olmalı.")
        return dict(employee=cmd.employee,name=person["name"],**payslip(cmd.gross,cmd.prior,month))
    source = sources.get(str(cmd.source))
    check(source and source["day"][:7]==cmd.month,"Bu ayda kaynak belge bulunamadı.")
    check(not any(x.get("source")==str(cmd.source) for x in records),"Bu hareket zaten işlendi.")
    net = money(source["net"])
    check(net>0,"Tutar en az bir kuruş olmalı.")
    vat = money(net*cmd.vat/100)
    return dict(**source,rate=cmd.vat,vat=str(vat),total=str(net+vat),
                number="TEST-"+cmd.request_id.hex.upper())


def journal(records,expenses,productions):
    rows, balances = [],{}
    def post(label,debits,credits):
        assert sum(debits.values())==sum(credits.values())
        for side,entries in enumerate([debits,credits]):
            for account,value in entries.items():
                if not value:
                    continue
                pair = balances.setdefault(account,[ZERO,ZERO])
                pair[side]+=value
                rows.append(dict(label=label,account=account,debit=str(value if not side else ZERO),
                                 credit=str(value if side else ZERO)))
    for x in records:
        if x.get("employee"):
            post(x["name"],{"720 İşçilik":D(x["cost"])},{"335 Personel":D(x["net"]),
                "360 Vergiler":D(x["tax"])+D(x["stamp"]),
                "361 Primler":D(x["sgk"])+D(x["unemployment"])+D(x["employer"])})
        elif x["sale"]:
            post(x["document"],{"120 Alıcılar":D(x["total"])},
                {"600 Satış":D(x["net"]),"391 Hesaplanan KDV":D(x["vat"])})
        else:
            post(x["document"],{"150 Hammadde":D(x["net"]),"191 İndirilecek KDV":D(x["vat"])},
                {"320 Satıcılar":D(x["total"])})
    for x in expenses:
        post(x["document"],{"770 Gider":money(x["amount"])},{"320 Satıcılar":money(x["amount"])})
    for x in productions:
        if "batch" in x:
            used,loss = money(x["input_cost"]),money(x["loss"])
            post(x["batch"],{"152 Mamul":used-loss,"659 Fire":loss},{"150 Hammadde":used})
        else:
            post(x["document"],{"620 Satış maliyeti":money(x["cost"])},{"152 Mamul":money(x["cost"])})
    return rows,[dict(account=k,debit=str(money(d)),credit=str(money(c))) for k,(d,c) in sorted(balances.items())]


def load(db,t,f,month):
    ops = read(db,t,f)
    sources,records = {},[]
    for ident,body in db.execute(text("""select request_id,body from mes_pilot.stock
        where tenant_id=:t and factory_id=:f and (body ? 'finance' or body->>'action'='delivery')
        order by recorded_at,request_id"""),dict(t=t,f=f)):
        if "finance" in body:
            records.append(body["finance"])
        else:
            r = body["purchase"]
            item = body["lines"][0]
            sources[str(ident)] = dict(sale=False,name=body["supplier_name"],day=r["received"],
                source=str(ident),material=item["material"],lot=r["lot"],kg=r["kg"],price=r["price"],
                document=r["document"],net=str(money(item["value"])))
    for x in ops["shipment"]:
        sources[x["id"]] = dict(sale=True,source=x["id"],net=str(money(x["amount"])),
            **{k:x[k] for k in ("day","name","material","lot","kg","price","document")})
    return ops,{k:v for k,v in sources.items() if v["day"][:7]==month},records


def admin(user,tenant,factory):
    permit(user,tenant,factory)
    check(user.platform_admin or "tenant_admin" in user.tenant_roles.get(tenant,()),"Şirket yöneticisi gerekli.",403)


@router.get("/{tenant}/{factory}")
def overview(tenant:str,factory:str,month:str=Query(pattern=PERIOD),user:UserContext=Depends(current_user)):
    admin(user,tenant,factory)
    with SessionLocal() as db:
        scope(db,tenant,factory)
        ops,sources,history = load(db,tenant,factory,month)
    records = [r for r in history if r["month"]==month]
    staff = []
    for code,x in ops["employee"].items():
        if not x["active"]:
            continue
        prior = next((r for r in reversed(history) if r.get("employee")==code),None)
        minutes = sum(s["minutes"] for s in ops["shift"].values() if s["employee"]==code
                      and not s.get("cancelled") and s["day"][:7]==month)
        staff.append(dict(code=code,name=x["name"],minutes=minutes,
                          prior=prior and prior["cumulative"],last=prior and prior["month"]))
    def current(key):
        return [x for x in ops[key] if x["day"][:7]==month]
    entries,trial = journal(records,[x for x in current("expense") if not x.get("payroll")],
                            current("production")+current("shipment"))
    used = {x.get("source") for x in records}
    taxes = {k:str(money(sum(D(x.get(k,0)) for x in records))) for k in ("tax","stamp","cost","net_pay")}
    taxes["net_pay"]=str(money(sum(D(x["net"]) for x in records if "employee" in x)))
    for sale,key in [(True,"output"),(False,"input")]:
        taxes[key]=str(money(sum(D(x["vat"]) for x in records if x.get("sale")==sale)))
    taxes["difference"]=str(D(taxes["output"])-D(taxes["input"]))
    return dict(staff=staff,pending=[v for k,v in sources.items() if k not in used],records=records,
                entries=entries,trial=trial,taxes=taxes)


@router.post("/{tenant}/{factory}")
def save(tenant:str,factory:str,cmd:Command,preview:bool=True,user:UserContext=Depends(current_user)):
    admin(user,tenant,factory)
    params = dict(t=tenant,f=factory,id=cmd.request_id,actor=user.subject)
    with SessionLocal() as db:
        scope(db,tenant,factory,True)
        raw = cmd.model_dump(mode="json")
        old = db.execute(text("""select actor,body from mes_pilot.stock where tenant_id=:t
            and factory_id=:f and request_id=:id"""),params).first()
        if old:
            check(old.actor==user.subject and old.body.get("command")==raw,"İşlem numarası kullanımda.")
            return old.body["finance"]
        ops,sources,history = load(db,tenant,factory,cmd.month)
        record = dict(month=cmd.month,**calculate(cmd,ops["employee"],sources,history))
        if not preview:
            append(db,params,dict(action="finance",command=raw,finance=record,lines=[]))
            db.commit()
        return record
