from decimal import Decimal as D
from uuid import uuid4

import pytest
from fastapi import HTTPException
from backend.app.finance import Payroll, Invoice, calculate, payslip, tariff, journal


@pytest.mark.parametrize("base,expected", [(190000,28500),(400000,70500),(1500000,367500),
                                          (5300000,1697500),(5300100,1697540)])
def test_wage_tariff(base,expected):
    assert tariff(D(base))==expected


@pytest.mark.parametrize("month", [1,7,12])
def test_floor(month):
    slip=payslip(D(33030),D("28075.50")*(month-1),month)
    assert slip["net"]=="28075.50"
    assert slip["cost"]=="40874.63"
    assert slip["tax"]==slip["stamp"]=="0.00"


def test_cap_and_balanced_ledger():
    slip=payslip(D(400000),D(0),1)
    assert D(slip["sgk"])==D(297270)*D(".14")
    _,trial=journal([dict(employee="E",name="A",**slip)],[],[])
    assert sum(D(x["debit"])-D(x["credit"]) for x in trial)==0


@pytest.mark.parametrize("rate",[1,10,20])
def test_vat_and_duplicate(rate):
    sid=uuid4()
    cmd=Invoice(action="invoice",request_id=uuid4(),source=sid,month="2026-12",vat=rate)
    src={str(sid):dict(source=str(sid),day="2026-12-25",net="100.00",sale=True,document="S")}
    row=calculate(cmd,{},src,[])
    assert D(row["total"])==100+rate
    with pytest.raises(HTTPException):
        calculate(cmd,{},src,[row])
    with pytest.raises(HTTPException):
        calculate(cmd,{}, {},[])


def test_carry_and_duplicate():
    staff={"E":dict(name="Test",active=True)}
    cmd=Payroll(action="payroll",month="2026-01",employee="E",request_id=uuid4(),gross=50000,prior=0)
    rows=[dict(month=cmd.month,**calculate(cmd,staff,{},[]))]
    for month in ["2026-01","2026-02","2026-03"]:
        with pytest.raises(HTTPException):
            calculate(cmd.model_copy(update=dict(month=month)),staff,{},rows)
    next_cmd=cmd.model_copy(update=dict(month="2026-02",prior=D(42500)))
    assert calculate(next_cmd,staff,{},rows)["cumulative"]=="85000.00"
