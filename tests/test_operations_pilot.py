from datetime import datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from fastapi import HTTPException
from backend.app import operations as op

NOW = datetime(2026, 12, 25, 12, tzinfo=op.TR)
DAY = NOW.date().isoformat()
BATCH = dict(material="Product", lot="L")
SALE = dict(action="shipment", day=DAY, customer="C", depot="Mamul",
            document="S", revision=1, kg=60, price=50, **BATCH)


@pytest.fixture
def book():
    rows = []
    stock = {("Mamul","finished","Product","L"):(Decimal(90),Decimal(2250))}

    def add(cls, **fields):
        cmd = cls(request_id=uuid4(), **fields)
        event = op.build(cmd, op.state(rows), stock, NOW)
        rows.append((NOW, cmd.request_id, event))
        return cmd.request_id

    add(op.Card, action="customer", code="C", name="Customer")
    return add, rows


def inspect(add, verdict="pass", revision=0):
    add(op.Inspection, action="quality", revision=revision, verdict=verdict,
        inspector="Q", test="density", result="ok", **BATCH)


@pytest.mark.parametrize("decision", ["hold","reject",None])
def test_quality_gate(book, decision):
    add, _ = book
    if decision:
        inspect(add, decision)
    with pytest.raises(HTTPException):
        add(op.Shipment, **SALE)


@pytest.mark.parametrize("changes", [dict(kg=91),dict(customer="other"),dict(depot="other"),
                                    dict(day="2026-12-26"),dict(day="2026-12-24"),dict(lot="x")])
def test_invalid_sale(book, changes):
    add, _ = book
    inspect(add)
    with pytest.raises(HTTPException):
        add(op.Shipment, **{**SALE,**changes})


def test_stale_approval(book):
    add, _ = book
    inspect(add)
    inspect(add,"hold",1)
    with pytest.raises(HTTPException):
        add(op.Shipment, **SALE)


def test_shipment_snapshot_and_period(book):
    add, rows = book
    inspect(add)
    add(op.Shipment, **SALE)
    assert rows[-1][2]["lines"][0]["kg"] == "-60"
    with pytest.raises(HTTPException):
        add(op.Shipment, **{**SALE,"document":"s"})
    add(op.Card,action="customer",code="C",name="Renamed",revision=1,active=False)
    with pytest.raises(HTTPException):
        add(op.Shipment, **{**SALE,"document":"B"})
    add(op.Expense,action="expense",document="E",day=DAY,category="Enerji",amount=100,note="test")
    data = op.state(rows)
    assert data["shipment"][0]["name"] == "Customer"
    assert Decimal(op.report(data,DAY,DAY)["contribution"]) == 1400
    assert Decimal(op.report(data,"2026-12-01","2026-12-24")["contribution"]) == 0


def test_night_overlap_cancel(book):
    add, rows = book
    add(op.Card,action="employee",code="E",name="Operator")
    args = dict(action="shift",employee="E",station="F1",shift="B")
    ident=add(op.Shift,day=DAY,start="22:00",end="06:00",**args)
    assert op.state(rows)["shift"][str(ident)]["minutes"]==480
    with pytest.raises(HTTPException):
        add(op.Shift,day="2026-12-26",start="05:59",end="08:00",**args)
    add(op.Cancel,action="cancel",assignment=ident,reason="leave")
    add(op.Shift,day="2026-12-26",start="05:59",end="08:00",**args)


def test_maintenance_closed_once(book):
    add, rows = book
    ticket=add(op.Maintenance,action="maintenance",document="M",day=DAY,
               station="F1",owner="A",note="check")
    add(op.Finish,action="complete",ticket=ticket,result="ok")
    with pytest.raises(HTTPException):
        add(op.Finish,action="complete",ticket=ticket,result="again")
