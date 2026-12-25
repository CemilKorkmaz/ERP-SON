from uuid import uuid4

import pytest
from fastapi import HTTPException
from backend.app.mes import Command, transition, permit
from backend.app.auth import UserContext


def command(action, rev=0, **kwargs):
    return Command(action=action, revision=rev, request_id=uuid4(), number="IE-1", **kwargs)


plan = dict(machine="oven", product="Al", target=95, start="2026-12-25T08:00+03:00",
            end="2026-12-25T16:00+03:00", shift="A")
entry = dict(shift="A", material="Külçe", lot="LOT", input=100, good=95, scrap=5, reason="Cüruf")


def run(c, orders):
    return transition(c, orders, {"oven"})[1]["status"]


def test_plan():
    assert run(command("plan", plan=plan), {}) == "planned"
    for changes in [dict(machine="other"), dict(end=plan["start"])]:
        with pytest.raises(HTTPException):
            run(command("plan", plan={**plan, **changes}), {})
    other = dict(plan, number="IE-2", status="running")
    with pytest.raises(HTTPException):
        run(command("plan", plan=plan), {"IE-2": other})
    assert run(command("plan", plan={**plan, "start":plan["end"], "end":"2026-12-26T00:00+03:00"}),
               {"IE-2": other}) == "planned"


def test_production():
    old = dict(plan, number="IE-1", revision=1, status="planned", entries=[])
    orders = {"IE-1": old}
    assert run(command("start", 1), orders) == "running"
    with pytest.raises(HTTPException):
        run(command("start", 1), {**orders, "IE-2": dict(old, number="IE-2", status="paused")})
    old["status"] = "running"
    assert run(command("pause", 1), orders) == "paused"
    assert run(command("entry", 1, entry=entry), orders) == "running"
    for bad in [command("entry", 1, entry={**entry, "good":99}),
                command("entry", 1, entry={**entry, "reason":""}),
                command("finish", 1), command("cancel", 1), command("pause", 0)]:
        with pytest.raises(HTTPException):
            run(bad, orders)
    old.update(status="paused", entries=[entry])
    assert run(command("resume", 1), orders) == "running"
    assert run(command("finish", 1), orders) == "finished"
    old["status"] = "finished"
    with pytest.raises(HTTPException):
        run(command("entry", 1, entry=entry), orders)


def test_permission():
    for code, allowed in [("viewer",False), ("operator",True), ("production_manager",True)]:
        user = UserContext("u",None,{"A":frozenset([code])},{"A":frozenset(["f"])})
        assert permit(user,"A","f") == allowed
        for tenant, factory in [("B","f"),("A","g")]:
            with pytest.raises(HTTPException):
                permit(user,tenant,factory)
