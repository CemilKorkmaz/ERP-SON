"""Factory-scoped, append-only warehouse journals; transfers and MES share the factory lock."""
import json
from decimal import Decimal, ROUND_HALF_UP
from typing import Literal
from uuid import UUID
from fastapi import APIRouter, Depends
from pydantic import Field
from sqlalchemy import text

from .auth import UserContext, current_user
from .database import SessionLocal
from .mes import Strict, check, permit, scope, TR

router = APIRouter(prefix="/api/stock")
RAW, FINISHED = "Hammadde", "Mamul"
PRECISION = Decimal("0.000000001")


class Movement(Strict):
    request_id: UUID
    action: Literal["warehouse", "receive", "transfer", "issue"]
    depot: str = Field(min_length=1, max_length=60)
    destination: str = Field(default="", max_length=60)
    kind: Literal["raw", "finished"] = "raw"
    material: str = Field(default="", max_length=180)
    lot: str = Field(default="", max_length=60)
    kg: Decimal | None = Field(default=None, gt=0, max_digits=12, decimal_places=3)
    price: Decimal | None = Field(default=None, gt=0, max_digits=12, decimal_places=4)
    note: str = Field(default="", max_length=120)


def manager(user, tenant):
    return user.platform_admin or bool(user.tenant_roles.get(tenant, set()) & {"tenant_admin", "factory_manager"})


def balances(db, tenant, factory):
    rows = db.execute(text("""select x->>'depot', x->>'kind', x->>'material', x->>'lot',
        sum((x->>'kg')::numeric), sum((x->>'value')::numeric)
        from mes_pilot.stock cross join lateral jsonb_array_elements(body->'lines') as x
        where tenant_id=:t and factory_id=:f group by 1,2,3,4
        having sum((x->>'kg')::numeric)>0 order by 1,2,3,4"""), {"t": tenant, "f": factory})
    stock = {(d,k,m,l):(kg,value) for d,k,m,l,kg,value in rows}
    depots = list(db.scalars(text("""select body->>'depot' from mes_pilot.stock
        where tenant_id=:t and factory_id=:f and body->>'action'='warehouse' order by recorded_at"""),
        {"t":tenant,"f":factory}))
    return stock, [RAW, FINISHED, *depots]


def line(key, kg, value):
    depot, kind, material, lot = key
    return dict(depot=depot,kind=kind,material=material,lot=lot,kg=str(kg),value=str(value))


def cost(stock, key, kg):
    available, value = stock.get(key, (Decimal(0),Decimal(0)))
    check(available >= kg, f"Yetersiz stok. Kullanılabilir miktar {available} kg.")
    return value if kg == available else (value*kg/available).quantize(PRECISION, ROUND_HALF_UP)


def manual(stock, depots, cmd):
    event = cmd.model_dump(mode="json",exclude={"request_id"})
    event["lines"] = []
    if cmd.action == "warehouse":
        check(cmd.depot.casefold() not in {x.casefold() for x in depots}, "Depo adı kullanımda.")
        return event
    check(cmd.depot in depots, "Depo bulunamadı.", 422)
    check(cmd.kg and cmd.material and cmd.lot, "Malzeme, lot ve miktar gerekli.", 422)
    key = (cmd.depot,cmd.kind,cmd.material,cmd.lot)
    if cmd.action == "receive":
        check(cmd.kind=="raw" and cmd.price and len(cmd.material)<=80, "Hammadde ve birim fiyat gerekli.",422)
        event["lines"] = [line(key,cmd.kg,cmd.kg*cmd.price)]
    else:
        value = cost(stock,key,cmd.kg)
        event["lines"] = [line(key,-cmd.kg,-value)]
        if cmd.action=="transfer":
            check(cmd.destination in depots and cmd.depot!=cmd.destination, "Farklı bir hedef depo seçin.",422)
            event["lines"].append(line((cmd.destination,*key[1:]),cmd.kg,value))
        else:
            check(cmd.note, "Çıkış açıklaması gerekli.",422)
    return event


def production(stock, depots, cmd, order):
    e = cmd.entry
    check(e.depot in depots and e.destination in depots, "Depo bulunamadı.",422)
    raw = (e.depot,"raw",e.material,e.lot)
    value = cost(stock,raw,e.input)
    loss = (value*e.scrap/e.input).quantize(PRECISION, ROUND_HALF_UP)
    product = order["product"] + (" · "+order["alloy"] if order.get("alloy") else "")
    batch = f"{cmd.number}-{cmd.revision+1}"
    lines = [line(raw,-e.input,-value)]
    if e.good:
        lines.append(line((e.destination,"finished",product,batch),e.good,value-loss))
    return dict(action="production",number=cmd.number,batch=batch,reason=e.reason,shift=e.shift,
                scrap=str(e.scrap),loss=str(loss),lines=lines)


def append(db, params, event):
    db.execute(text("""insert into mes_pilot.stock(tenant_id,factory_id,request_id,actor,body)
        values (:t,:f,:id,:actor,cast(:body as jsonb))"""),{**params,"body":json.dumps(event)})


@router.get("/{tenant}/{factory}")
def inventory(tenant:str,factory:str,user:UserContext=Depends(current_user)):
    permit(user,tenant,factory)
    admin = manager(user,tenant)
    with SessionLocal() as db:
        scope(db,tenant,factory)
        stock,depots = balances(db,tenant,factory)
        items = []
        for key,(kg,value) in stock.items():
            item = line(key,kg,value)
            if admin:
                item["price"] = str(value/kg)
            else:
                item.pop("value")
            items.append(item)
        history = []
        for at,body in db.execute(text("""select recorded_at,body from mes_pilot.stock
           where tenant_id=:t and factory_id=:f
           and (not (body ? 'ops') or body->>'action'='shipment') and body->>'action' not in ('finance','supplier','order','close')
           order by recorded_at desc limit 200"""),{"t":tenant,"f":factory}):
            ops = body.pop("ops", None)
            summary = body.pop("summary", None)
            if ops and admin:
                body.update(document=ops["document"], received=ops["day"], price=ops["price"], customer=summary["name"])
            purchase = body.pop("purchase", None)
            if purchase and admin:
                body.update(document=purchase["document"], received=purchase["received"], price=purchase["price"])
            if not admin:
                for k in ("loss","price","note","supplier_name"):
                    body.pop(k,None)
                for x in body["lines"]:
                    x.pop("value",None)
            history.append({**body,"at":at.astimezone(TR).isoformat()})
        total = db.execute(text("""select sum((body->>'scrap')::numeric),sum((body->>'loss')::numeric)
           from mes_pilot.stock where tenant_id=:t and factory_id=:f"""),{"t":tenant,"f":factory}).one()
        return dict(write=admin,depots=depots,items=items,history=history,scrap=str(total[0] or 0),
                    loss=str(total[1] or 0) if admin else None)


@router.post("/{tenant}/{factory}")
def move(tenant:str,factory:str,cmd:Movement,user:UserContext=Depends(current_user)):
    permit(user,tenant,factory)
    check(manager(user,tenant),"Depo yönetimi yetkisi gerekli.",403)
    params = dict(t=tenant,f=factory,id=cmd.request_id,actor=user.subject)
    with SessionLocal() as db:
        scope(db,tenant,factory,True)
        prev = db.execute(text("""select actor,body from mes_pilot.stock
            where tenant_id=:t and factory_id=:f and request_id=:id"""),params).first()
        if prev:
            check(prev.actor==user.subject and cmd.model_dump(mode="json",exclude={"request_id"}) ==
                  {k:v for k,v in prev.body.items() if k!="lines"},"İşlem numarası kullanımda.")
            return {"duplicate":True}
        if cmd.kind=="finished" and cmd.action=="issue":
            from .operations import read
            decision = read(db,tenant,factory)["latest"].get((cmd.material,cmd.lot))
            check(not decision or decision["verdict"]=="pass","Bu parti kalite kontrolünde bloke edildi.")
        event = manual(*balances(db,tenant,factory),cmd)
        append(db,params,event)
        db.commit()
        return {"duplicate":False}
