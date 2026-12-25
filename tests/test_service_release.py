"""Exercise service release transitions without a PLC or network."""
import json
import sqlite3
from contextlib import closing
from unittest.mock import patch
from windows.service_updates import ServiceUpdates


def test_service_release_recovery(tmp_path):
    profile=tmp_path/"commissioning.json"
    profile.write_text("{}")
    data=tmp_path/"production-data"
    data.mkdir()
    db=data/"gateway.sqlite3"
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("create table outbound(id text)")
        conn.execute("insert into outbound values ('pending')")
        conn.commit()
    worker=tmp_path/"old.exe"
    with patch("windows.service_updates.validate",return_value={
            "backend_url":"https://forgeos-erp-pilot.onrender.com","machines":[1,2,3],
            "poll_interval_seconds":5}),patch.object(ServiceUpdates,"flush"):
        u=ServiceUpdates.open(worker,profile)
        u.ready=1
        assert u.transition(True,0)
        assert u.current()==u.home/"1"/"ForgeOS-Gateway.exe"
        u.reset()
        assert u.tick(95)
        assert u.transition(True,1)
        assert u.current()==worker
        assert json.loads((u.home/"last.json").read_text())["code"]=="U06"
        u.ready=2
        u.transition(True,0)
        u=ServiceUpdates.open(worker,profile)
        assert u.current()==worker
        assert json.loads((u.home/"last.json").read_text())["code"]=="U07"
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("select id from outbound").fetchall()==[("pending",)]
