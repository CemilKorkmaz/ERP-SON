from decimal import Decimal
from uuid import uuid4

import pytest
from fastapi import HTTPException

from backend.app.purchasing import Supplier, Receipt, Order, Close, build, snapshot


@pytest.fixture
def journal():
    events = []

    def add(cls, **kw):
        command = cls(request_id=uuid4(), **kw)
        event = build(command, *snapshot(events), ["Raw"])
        events.append(event)
        return event

    assert not add(Supplier, action="supplier", code="A", name="Alpha")["lines"]
    assert not add(Order, action="order", supplier="a", number="PO", material="Al",
                   kg=120, price=23, ordered="2025-01-01", due="2025-02-01")["lines"]
    return events, add


def receive(add, revision=1, kg=60, price=20, doc="D", **kwargs):
    args = dict(action="delivery", number="po", revision=revision, kg=kg,
                price=price, document=doc, depot="Raw", lot="L", received="2025-01-20")
    return add(Receipt, **{**args, **kwargs})


def test_partial_prices_and_historical_name(journal):
    events, add = journal
    add(Supplier, action="supplier", code="A", name="Beta", revision=1)
    assert Decimal(receive(add)["lines"][0]["value"]) == 1200
    assert snapshot(events)[1]["po"]["status"] == "partial"
    receive(add, 2, price=30, doc="E")
    suppliers, orders, receipts = snapshot(events)
    assert suppliers["a"]["name"] == "Beta"
    assert orders["po"]["status"] == "done"
    assert orders["po"]["total"] == "3000"
    assert receipts[1]["quoted"] == "23"
    assert receipts[1]["supplier_name"] == "Alpha"
    assert receipts[1]["number"] == "PO"
    assert receipts[1]["supplier"] == "A"


@pytest.mark.parametrize("override", [
    dict(revision=1), dict(doc="d"), dict(kg=61), dict(depot="Other"),
    dict(received="2024-12-31"), dict(received="2099-01-01"),
])
def test_rejected_receipts_leave_balance(journal, override):
    events, add = journal
    receive(add)
    with pytest.raises(HTTPException):
        receive(add, **{"revision": 2, "doc": "E", **override})
    assert snapshot(events)[1]["po"]["remaining"] == "60"


def test_closing_partial_preserves_receipt(journal):
    events, add = journal
    receive(add)
    assert not add(Close, action="close", number="PO", revision=2, reason="Cancelled")["lines"]
    with pytest.raises(HTTPException):
        receive(add, 3, doc="E")
    assert snapshot(events)[1]["po"]["delivered"] == "60"


def test_supplier_revision_and_deactivation(journal):
    events, add = journal
    with pytest.raises(HTTPException):
        add(Supplier, action="supplier", code="a", name="Other")
    add(Supplier, action="supplier", code="A", name="Alpha", revision=1, active=False)
    with pytest.raises(HTTPException):
        add(Order, action="order", supplier="A", number="2", material="Al",
            kg=1, price=1, ordered="2025-01-01", due="2025-01-01")
