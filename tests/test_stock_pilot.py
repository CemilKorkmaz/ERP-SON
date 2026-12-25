from decimal import Decimal as D
from uuid import uuid4

import pytest
from fastapi import HTTPException

from backend.app.mes import Command
from backend.app.stock import Movement, manual, production, manager
from backend.app.auth import UserContext


depots = ["Hammadde", "Mamul"]
raw = ("Hammadde", "raw", "Al", "L")
stock = {raw: (D("120"), D("3000"))}


def command(**kw):
    return Command(number="IE1", revision=2, request_id=uuid4(), action="entry",
                   entry={**dict(shift="A", material="Al", lot="L", input=100, good=90,
                                 scrap=10, reason="Cüruf"), **kw})


def movement(**kw):
    return Movement(request_id=uuid4(), depot="Hammadde", material="Al", lot="L", **kw)


def test_mass_and_value():
    event = production(stock, depots, command(), {"product":"Alüminyum"})
    source, dest = event["lines"]
    assert source["kg"] == "-100" and dest["kg"] == "90"
    assert D(event["loss"]) == 250 and D(dest["value"]) == 2250
    assert D(source["value"]) + D(dest["value"]) + D(event["loss"]) == 0
    assert dest["depot"] == "Mamul" and dest["lot"] == "IE1-3"


def test_shortage_and_invalid_source():
    for cmd in [command(lot="other"), command(input=130,good=120),command(destination="absent")]:
        with pytest.raises(HTTPException):
            production(stock,depots,cmd,{"product":"Al"})
    assert stock[raw][0] == 120


def test_transfer_conserves_value_and_quantity():
    e = manual(stock, depots, movement(action="transfer", kg="20.001", destination="Mamul"))
    assert sum(D(row["value"]) for row in e["lines"]) == 0
    assert sum(D(row["kg"]) for row in e["lines"]) == 0
    with pytest.raises(HTTPException):
        manual(stock,depots,movement(action="transfer",kg=121,destination="Mamul"))


def test_receipts_and_cost_visibility():
    event=manual({},depots,movement(action="receive",kg="1.234",price="22.3333"))
    assert D(event["lines"][0]["value"]) == D("1.234")*D("22.3333")
    for code in ["viewer","operator","production_manager"]:
        assert not manager(UserContext("u",None,{"t":frozenset([code])}),"t")
    with pytest.raises(HTTPException):
        manual({},depots,movement(action="receive",kg=10,price=1,kind="finished"))
