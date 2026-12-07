"""Opt-in PostgreSQL integration tests; CI uses a disposable PostgreSQL 17 service."""
from __future__ import annotations
import json, os, time, uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pytest
from sqlalchemy import create_engine, event, select, func
from sqlalchemy.orm import sessionmaker

ROOT=Path(__file__).resolve().parents[2]

@pytest.fixture(scope="module")
def pg_schema():
    if os.getenv("ERPSON_PG_TEST_ENABLE")!="1" or not os.getenv("ERPSON_PG_TEST_URL"):
        pytest.skip("Set ERPSON_PG_TEST_ENABLE=1 and a disposable ERPSON_PG_TEST_URL for PostgreSQL integration")
    url=os.environ["ERPSON_PG_TEST_URL"]
    admin=create_engine(url,pool_pre_ping=True)
    schema="phase231_"+uuid.uuid4().hex[:16]
    with admin.begin() as conn: conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    engine=create_engine(url,pool_pre_ping=True,connect_args={"options":f"-csearch_path={schema}"})
    from backend.app.database import Base
    from backend.app import main
    original_session,original_env,original_rtt=main.SessionLocal,main.APP_ENV,main._test_db_rtt_ms
    original_app_env=os.environ.get("APP_ENV");original_delay=os.environ.get("ERPSON_TEST_DB_RTT_MS")
    Session=sessionmaker(bind=engine,expire_on_commit=False)
    main.SessionLocal=Session;main.APP_ENV="test";main._test_db_rtt_ms=0
    event.listen(engine,"before_cursor_execute",main._measure_ingest_sql_start)
    event.listen(engine,"after_cursor_execute",main._measure_ingest_sql_end)
    try:
        Base.metadata.create_all(engine)
        main.ensure_local_demo_seed()
        yield {"engine":engine,"session":Session,"main":main,"schema":schema}
    finally:
        main.SessionLocal=original_session;main.APP_ENV=original_env;main._test_db_rtt_ms=original_rtt
        if original_app_env is None:os.environ.pop("APP_ENV",None)
        else:os.environ["APP_ENV"]=original_app_env
        if original_delay is None:os.environ.pop("ERPSON_TEST_DB_RTT_MS",None)
        else:os.environ["ERPSON_TEST_DB_RTT_MS"]=original_delay
        event.remove(engine,"before_cursor_execute",main._measure_ingest_sql_start)
        event.remove(engine,"after_cursor_execute",main._measure_ingest_sql_end)
        engine.dispose()
        # Drop only this unpredictable test-created schema, never public/user tables.
        with admin.begin() as conn: conn.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
        admin.dispose()


def payload(mid:str,machine_id:str,stamp:datetime,alarm:bool=False,temp:float=700):
    return {"schema_version":1,"message_id":mid,"tenant_id":"demo-tenant","factory_id":"demo-factory",
        "gateway_id":"demo-gateway","machine_id":machine_id,"timestamp":stamp.astimezone(timezone.utc).isoformat(),
        "gateway_received_at":datetime.now(timezone.utc).isoformat(),"source":"simulation","quality":"GOOD",
        "values":{"temperature_actual":temp,"temperature_target":750,"alarm_active":alarm}}


def test_postgresql_former_lookup_pattern_vs_bulk_statements(pg_schema):
    main=pg_schema["main"];Session=pg_schema["session"]
    base=datetime(2026,12,1,10,0,tzinfo=timezone.utc)
    messages=[payload(str(uuid.uuid4()),"furnace-melt-01",base+timedelta(seconds=i),temp=700+i) for i in range(40)]
    # Reproduce the former per-message ORM lookups and append writes under the same PostgreSQL driver.
    legacy={"sql_statements":0,"executemany_calls":0,"db_execute_ms":0.0,"db_transaction_ms":0.0}
    token=main._ingest_sql_stats.set(legacy)
    with Session() as db:
        try:
            for item in messages:
                db.get(main.Tenant,item["tenant_id"]);db.get(main.Factory,item["factory_id"])
                db.get(main.Gateway,item["gateway_id"]);db.get(main.Machine,item["machine_id"])
                db.get(main.TelemetryIngestionReceipt,item["message_id"])
                snapshot=db.get(main.MachineLatestValue,(item["tenant_id"],item["machine_id"]))
                db.scalar(select(main.AlarmEvent).where(main.AlarmEvent.tenant_id==item["tenant_id"],
                    main.AlarmEvent.factory_id==item["factory_id"],main.AlarmEvent.machine_id==item["machine_id"],
                    main.AlarmEvent.alarm_code=="alarm_active",main.AlarmEvent.status=="active"))
                if snapshot is None:
                    snapshot=main.MachineLatestValue(tenant_id=item["tenant_id"],machine_id=item["machine_id"],
                        factory_id=item["factory_id"],gateway_id=item["gateway_id"],timestamp=base,
                        message_id="legacy-probe",quality="GOOD",source="simulation",values_json={})
                    db.add(snapshot)
                db.add(main.Telemetry(message_id=item["message_id"],tenant_id=item["tenant_id"],factory_id=item["factory_id"],
                    gateway_id=item["gateway_id"],machine_id=item["machine_id"],timestamp=datetime.fromisoformat(item["timestamp"]),
                    gateway_received_at=datetime.now(timezone.utc),source=item["source"],quality=item["quality"],values_json=item["values"]))
                db.add(main.TelemetryIngestionReceipt(message_id=item["message_id"],tenant_id=item["tenant_id"],
                    factory_id=item["factory_id"],gateway_id=item["gateway_id"],payload_hash="a"*64,disposition="inserted"))
            db.flush();db.rollback()
        finally:main._ingest_sql_stats.reset(token)
    bulk={"sql_statements":0,"executemany_calls":0,"db_execute_ms":0.0,"db_transaction_ms":0.0}
    token=main._ingest_sql_stats.set(bulk)
    try:outcomes=main.persist_batch_sync([main.TelemetryIn.model_validate(item) for item in messages])
    finally:main._ingest_sql_stats.reset(token)
    assert all(x["accepted"] and x["status"]=="inserted" for x in outcomes)
    assert bulk["sql_statements"]<=10 and bulk["executemany_calls"]==2
    assert legacy["sql_statements"]>bulk["sql_statements"]*4
    print("PHASE231_PG_SQL_PROFILE "+json.dumps({"records":len(messages),"former_pattern_statement_calls":legacy["sql_statements"],
        "bulk_statement_calls":bulk["sql_statements"],"bulk_executemany_calls":bulk["executemany_calls"],
        "former_db_execute_ms":round(legacy["db_execute_ms"],2),"bulk_db_execute_ms":round(bulk["db_execute_ms"],2)},sort_keys=True))


def test_postgresql_concurrent_old_sample_cannot_erase_snapshot_or_active_alarm(pg_schema):
    main=pg_schema["main"];Session=pg_schema["session"]
    base=datetime.now(timezone.utc)+timedelta(minutes=1)
    older=payload(str(uuid.uuid4()),"furnace-hold-01",base+timedelta(seconds=1),True,801)
    newer=payload(str(uuid.uuid4()),"furnace-hold-01",base+timedelta(seconds=2),True,802)
    def insert(row):return main.persist_batch_sync([main.TelemetryIn.model_validate(row)])[0]
    with ThreadPoolExecutor(max_workers=2) as pool:outcomes=list(pool.map(insert,[older,newer]))
    assert all(x["accepted"] for x in outcomes)
    with Session() as db:
        latest=db.get(main.MachineLatestValue,("demo-tenant","furnace-hold-01"))
        active=db.scalar(select(func.count()).select_from(main.AlarmEvent).where(
            main.AlarmEvent.tenant_id=="demo-tenant",main.AlarmEvent.machine_id=="furnace-hold-01",
            main.AlarmEvent.alarm_code=="alarm_active",main.AlarmEvent.status=="active"))
        assert latest.message_id==newer["message_id"] and latest.values_json["temperature_actual"]==802 and active==1
    cleared=payload(str(uuid.uuid4()),"furnace-hold-01",base+timedelta(seconds=3),False,803)
    assert insert(cleared)["accepted"]
    with Session() as db:
        latest=db.get(main.MachineLatestValue,("demo-tenant","furnace-hold-01"))
        active=db.scalar(select(func.count()).select_from(main.AlarmEvent).where(
            main.AlarmEvent.tenant_id=="demo-tenant",main.AlarmEvent.machine_id=="furnace-hold-01",
            main.AlarmEvent.alarm_code=="alarm_active",main.AlarmEvent.status=="active"))
        ended=db.scalar(select(func.count()).select_from(main.AlarmEvent).where(
            main.AlarmEvent.tenant_id=="demo-tenant",main.AlarmEvent.machine_id=="furnace-hold-01",
            main.AlarmEvent.alarm_code=="alarm_active",main.AlarmEvent.status=="ended"))
        assert latest.message_id==cleared["message_id"] and active==0 and ended==1


def test_postgresql_artificial_50_150_250ms_per_statement_profiles(pg_schema):
    main=pg_schema["main"];measurements=[]
    for delay in (50,150,250):
        main.APP_ENV="benchmark";main._test_db_rtt_ms=delay;os.environ["APP_ENV"]="benchmark";os.environ["ERPSON_TEST_DB_RTT_MS"]=str(delay)
        stats={"sql_statements":0,"executemany_calls":0,"db_execute_ms":0.0,"db_transaction_ms":0.0}
        token=main._ingest_sql_stats.set(stats);start=time.perf_counter()
        row=payload(str(uuid.uuid4()),"furnace-homo-01",datetime.now(timezone.utc)+timedelta(seconds=delay),False,710+delay/1000)
        try:outcome=main.persist_batch_sync([main.TelemetryIn.model_validate(row)])[0]
        finally:main._ingest_sql_stats.reset(token)
        total_ms=(time.perf_counter()-start)*1000
        assert outcome["accepted"] and stats["sql_statements"]>=5
        assert stats["db_execute_ms"]>=stats["sql_statements"]*delay*.95
        measurements.append({"artificial_statement_delay_ms":delay,"sql_statements":stats["sql_statements"],
            "db_execute_ms":round(stats["db_execute_ms"],2),"total_ms":round(total_ms,2)})
    assert measurements[0]["total_ms"]<measurements[1]["total_ms"]<measurements[2]["total_ms"]
    print("PHASE231_ARTIFICIAL_DB_DELAY_PROFILE "+json.dumps(measurements,sort_keys=True))
    main._test_db_rtt_ms=0;main.APP_ENV="test";os.environ["APP_ENV"]="test";os.environ.pop("ERPSON_TEST_DB_RTT_MS",None)
