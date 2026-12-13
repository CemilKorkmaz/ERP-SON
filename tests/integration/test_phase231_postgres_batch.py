"""Opt-in PostgreSQL integration tests; CI uses a disposable PostgreSQL 17 service."""
from __future__ import annotations
import json, os, time, uuid, threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pytest
from sqlalchemy import create_engine, event, select, func, text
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


def emit_profile(label:str,data):
    encoded=json.dumps(data,sort_keys=True,separators=(",",":"))
    print(f"PHASE231_{label} {encoded}")
    if os.getenv("GITHUB_ACTIONS")=="true":
        safe=encoded.replace("%","%25").replace("\r","%0D").replace("\n","%0A").replace(":","%3A")
        print(f"::notice title=Phase 2.3.1 {label}::{safe}")


def test_postgresql_former_lookup_pattern_vs_bulk_statements(pg_schema):
    main=pg_schema["main"];Session=pg_schema["session"]
    base=datetime(2026,12,1,10,0,tzinfo=timezone.utc)
    messages=[payload(str(uuid.uuid4()),"furnace-melt-01",base+timedelta(seconds=i),temp=700+i) for i in range(40)]
    # Reproduce former per-message ORM lookups and append writes under the same PostgreSQL driver.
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
    emit_profile("PG_SQL_PROFILE",{"records":len(messages),"former_pattern_statement_calls":legacy["sql_statements"],
        "bulk_statement_calls":bulk["sql_statements"],"bulk_executemany_calls":bulk["executemany_calls"],
        "former_db_execute_ms":round(legacy["db_execute_ms"],2),"bulk_db_execute_ms":round(bulk["db_execute_ms"],2)})


def _legacy_pattern_profile(main,Session,rows):
    stats={"sql_statements":0,"executemany_calls":0,"db_execute_ms":0.0,"db_transaction_ms":0.0}
    base=datetime.now(timezone.utc)
    token=main._ingest_sql_stats.set(stats)
    with Session() as db:
        try:
            for item in rows:
                db.get(main.Tenant,item["tenant_id"]);db.get(main.Factory,item["factory_id"])
                db.get(main.Gateway,item["gateway_id"]);db.get(main.Machine,item["machine_id"])
                db.get(main.TelemetryIngestionReceipt,item["message_id"])
                snapshot=db.get(main.MachineLatestValue,(item["tenant_id"],item["machine_id"]))
                db.scalar(select(main.AlarmEvent).where(main.AlarmEvent.tenant_id==item["tenant_id"],
                    main.AlarmEvent.factory_id==item["factory_id"],main.AlarmEvent.machine_id==item["machine_id"],
                    main.AlarmEvent.alarm_code=="alarm_active",main.AlarmEvent.status=="active"))
                if snapshot is None:
                    db.add(main.MachineLatestValue(tenant_id=item["tenant_id"],machine_id=item["machine_id"],
                        factory_id=item["factory_id"],gateway_id=item["gateway_id"],timestamp=base,
                        message_id="legacy-probe",quality="GOOD",source="simulation",values_json={}))
                db.add(main.Telemetry(message_id=item["message_id"],tenant_id=item["tenant_id"],factory_id=item["factory_id"],
                    gateway_id=item["gateway_id"],machine_id=item["machine_id"],timestamp=datetime.fromisoformat(item["timestamp"]),
                    gateway_received_at=datetime.now(timezone.utc),source=item["source"],quality=item["quality"],values_json=item["values"]))
                db.add(main.TelemetryIngestionReceipt(message_id=item["message_id"],tenant_id=item["tenant_id"],
                    factory_id=item["factory_id"],gateway_id=item["gateway_id"],payload_hash="a"*64,disposition="inserted"))
            db.flush();db.rollback()
        finally:main._ingest_sql_stats.reset(token)
    return stats


def test_postgresql_statement_counts_for_25_50_100_message_batches(pg_schema):
    main=pg_schema["main"];Session=pg_schema["session"]
    profiles=[];base=datetime.now(timezone.utc)+timedelta(hours=1)
    for count in (25,50,100):
        rows=[payload(str(uuid.uuid4()),("furnace-melt-01","furnace-hold-01","furnace-homo-01")[i%3],
            base+timedelta(seconds=i),temp=720+i/100) for i in range(count)]
        legacy=_legacy_pattern_profile(main,Session,rows)
        stats={"sql_statements":0,"executemany_calls":0,"db_execute_ms":0.0,"db_transaction_ms":0.0}
        token=main._ingest_sql_stats.set(stats);started=time.perf_counter()
        try:outcomes=main.persist_batch_sync([main.TelemetryIn.model_validate(row) for row in rows])
        finally:main._ingest_sql_stats.reset(token)
        total_ms=(time.perf_counter()-started)*1000
        assert all(row["accepted"] for row in outcomes)
        assert stats["sql_statements"]<=10 and stats["executemany_calls"]==2
        assert legacy["sql_statements"]>stats["sql_statements"]*4
        profiles.append({"messages":count,"former_sql_calls":legacy["sql_statements"],
            "bulk_sql_calls":stats["sql_statements"],"bulk_executemany_calls":stats["executemany_calls"],
            "former_db_execute_ms":round(legacy["db_execute_ms"],2),"bulk_db_execute_ms":round(stats["db_execute_ms"],2),
            "bulk_transaction_ms":round(stats["db_transaction_ms"],2),"bulk_wall_ms":round(total_ms,2)})
    emit_profile("PG_BATCH_SIZE_COMPARISON",profiles)


def test_postgresql_duplicate_receipt_conflict_and_transaction_failure_never_ack(pg_schema):
    main=pg_schema["main"];Session=pg_schema["session"]
    base=datetime.now(timezone.utc)+timedelta(hours=2);mid=str(uuid.uuid4())
    original=payload(mid,"furnace-melt-01",base,temp=733)
    persist=lambda row:main.persist_batch_sync([main.TelemetryIn.model_validate(row)])[0]
    first=persist(original);retry=persist(original)
    conflicting={**original,"values":{**original["values"],"temperature_actual":734}}
    conflict=persist(conflicting)
    assert first["accepted"] and first["status"]=="inserted"
    assert retry["accepted"] and retry["duplicate"] and retry["status"]=="duplicate"
    assert not conflict["accepted"] and conflict["status"]=="rejected"
    with Session() as db:
        assert db.scalar(select(func.count()).select_from(main.Telemetry).where(main.Telemetry.message_id==mid))==1
        assert db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
            main.TelemetryIngestionReceipt.message_id==mid))==1

    failed_id=str(uuid.uuid4());failed_row=payload(failed_id,"furnace-hold-01",base+timedelta(seconds=1))
    def fail_before_commit(_session):raise RuntimeError("injected test-only commit failure")
    original_session=main.SessionLocal;main.SessionLocal=Session
    event.listen(Session.class_,"before_commit",fail_before_commit)
    try:failed=persist(failed_row)
    finally:
        event.remove(Session.class_,"before_commit",fail_before_commit)
        main.SessionLocal=original_session
    assert not failed["accepted"] and failed["status"]=="retry"
    with Session() as db:
        assert db.scalar(select(func.count()).select_from(main.Telemetry).where(main.Telemetry.message_id==failed_id))==0
        assert db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
            main.TelemetryIngestionReceipt.message_id==failed_id))==0


def test_postgresql_concurrent_old_sample_cannot_erase_snapshot_or_active_alarm(pg_schema):
    main=pg_schema["main"];Session=pg_schema["session"]
    base=datetime.now(timezone.utc)+timedelta(hours=2)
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


def test_postgresql_gateway_authorization_and_http_ack_only_after_commit(pg_schema):
    from fastapi.testclient import TestClient
    main=pg_schema["main"];Session=pg_schema["session"]
    client=TestClient(main.app);stamp=datetime.now(timezone.utc)+timedelta(hours=3)
    original_env=main.APP_ENV;main.APP_ENV="production"
    try:
        denied=payload(str(uuid.uuid4()),"furnace-melt-01",stamp);denied["source"]="opcua"
        response=client.post("/api/telemetry/ingest/batch",json={"messages":[denied]},headers={"X-Gateway-Token":"not-the-token"})
        assert response.status_code==401
        cross_tenant={**denied,"message_id":str(uuid.uuid4()),"tenant_id":"other-demo-tenant","factory_id":"other-demo-factory"}
        response=client.post("/api/telemetry/ingest/batch",json={"messages":[cross_tenant]},
            headers={"X-Gateway-Token":"demo-gateway-token"})
        assert response.status_code==401
        accepted=payload(str(uuid.uuid4()),"furnace-melt-01",stamp+timedelta(seconds=1));accepted["source"]="opcua"
        response=client.post("/api/telemetry/ingest/batch",json={"messages":[accepted]},headers={"X-Gateway-Token":"demo-gateway-token"})
        assert response.status_code==200 and response.json()["results"][0]["accepted"] is True
        wrong_machine={**accepted,"message_id":str(uuid.uuid4()),"machine_id":"other-furnace-01",
            "timestamp":(stamp+timedelta(seconds=2)).isoformat()}
        response=client.post("/api/telemetry/ingest/batch",json={"messages":[wrong_machine]},
            headers={"X-Gateway-Token":"demo-gateway-token"})
        assert response.status_code==200 and response.json()["accepted_count"]==0
        assert response.json()["results"][0]["status"]=="rejected"
    finally:main.APP_ENV=original_env
    with Session() as db:
        assert db.scalar(select(func.count()).select_from(main.Telemetry).where(
            main.Telemetry.message_id==accepted["message_id"]))==1

    failed=payload(str(uuid.uuid4()),"furnace-hold-01",stamp+timedelta(seconds=2))
    def fail_before_commit(_session):raise RuntimeError("injected test-only commit failure")
    event.listen(Session.class_,"before_commit",fail_before_commit)
    try:
        response=client.post("/api/telemetry/ingest/batch",json={"messages":[failed]},
            headers={"X-Gateway-Token":"demo-gateway-token"})
    finally:event.remove(Session.class_,"before_commit",fail_before_commit)
    assert response.status_code==500
    detail=response.json()["detail"]
    assert detail["error_category"]=="unexpected_application_error"
    assert detail["failure_stage"]=="transaction_commit"
    assert isinstance(detail["duration_ms"],(int,float))
    with Session() as db:
        assert db.scalar(select(func.count()).select_from(main.Telemetry).where(
            main.Telemetry.message_id==failed["message_id"]))==0
        assert db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
            main.TelemetryIngestionReceipt.message_id==failed["message_id"]))==0


def test_postgresql_3500_history_messages_drain_while_live_batch_is_acked(pg_schema,tmp_path):
    from fastapi.testclient import TestClient
    from gateway.core import HttpDelivery, StoreAndForward
    main=pg_schema["main"];Session=pg_schema["session"]
    store=StoreAndForward(str(tmp_path/"phase231-postgres-backlog.sqlite3"))
    base=datetime.now(timezone.utc)-timedelta(days=2);history_ids=[];history_rows=[]
    machines=("furnace-melt-01","furnace-hold-01","furnace-homo-01")
    for i in range(3500):
        row=payload(str(uuid.uuid4()),machines[i%3],base+timedelta(milliseconds=i),False,680+i%40)
        history_ids.append(row["message_id"]);history_rows.append((row["message_id"],json.dumps(row),
            datetime.now(timezone.utc).isoformat(),0,None,0.0,"history",None,None,0))
    with store.lock:
        store.db.executemany("INSERT INTO outbound(message_id,payload,created_at,attempts,last_error,retry_after,lane,lease_owner,lease_until,error_blocked) VALUES(?,?,?,?,?,?,?,?,?,?)",history_rows)
        store.db.commit()
    live_ids=[];live_stamp=datetime.now(timezone.utc)+timedelta(hours=6)
    for machine in machines:
        row=payload(str(uuid.uuid4()),machine,live_stamp,False,740)
        live_ids.append(row["message_id"]);store.enqueue(row)
    assert store.metrics()["history_pending"]==3500 and store.metrics()["live_pending"]==len(live_ids)

    class TestApiClient:
        def __init__(self,api):self.api=api
        def post(self,_url,json,headers):return self.api.post("/api/telemetry/ingest/batch",json=json,headers=headers)
        def close(self):pass

    started=time.perf_counter();live_elapsed_ms=None;history_acked=0
    try:
        with TestClient(main.app) as api:
            delivery=HttpDelivery(store,"http://testserver","demo-gateway-token",batch_size=50,max_concurrency=2,
                identity={"tenant_id":"demo-tenant","factory_id":"demo-factory","gateway_id":"demo-gateway"})
            delivery.client=TestApiClient(api)
            def drain_history():
                acked=0
                while store.metrics()["history_pending"]:
                    sent=delivery.send_lane_once("history")
                    if not sent:raise AssertionError("History lane returned no ACK while history rows remained")
                    acked+=sent
                return acked
            with ThreadPoolExecutor(max_workers=2) as pool:
                history_future=pool.submit(drain_history)
                live_started=time.perf_counter();live_acked=delivery.send_lane_once("live")
                live_elapsed_ms=(time.perf_counter()-live_started)*1000
                history_acked=history_future.result(timeout=180)
            assert live_acked==len(live_ids) and history_acked==3500
            assert store.count()==0 and store.metrics()["error_queue"]==0
            delivery.close()
    finally:store.close()
    elapsed=time.perf_counter()-started
    expected=set(history_ids+live_ids)
    with Session() as db:
        telemetry_ids=set(db.scalars(select(main.Telemetry.message_id).where(main.Telemetry.message_id.in_(expected))).all())
        receipt_ids=set(db.scalars(select(main.TelemetryIngestionReceipt.message_id).where(
            main.TelemetryIngestionReceipt.message_id.in_(expected))).all())
        assert telemetry_ids==expected and receipt_ids==expected
    emit_profile("PG_BACKLOG_LANES",{"history_start":3500,"live_start":len(live_ids),
        "history_acked":history_acked,"live_acked":live_acked,"history_remaining":0,"live_remaining":0,
        "error_queue":0,"elapsed_seconds":round(elapsed,3),"history_ack_per_second":round(history_acked/elapsed,2),
        "live_queue_to_ack_ms":round(live_elapsed_ms or 0,2),"unique_id_set_equal":True,
        "duplicate_ids":len(expected)-len(telemetry_ids),"retry_ids":0,"rejected_ids":0})


def test_postgresql_600_message_burst_collects_every_batch(pg_schema):
    """Always-on short CI burst retains all 12 results under the 600/50/6 acceptance profile."""
    from concurrent.futures import ThreadPoolExecutor
    from fastapi.testclient import TestClient
    main=pg_schema["main"];Session=pg_schema["session"]
    base=datetime.now(timezone.utc)+timedelta(hours=6)
    rows=[payload(str(uuid.uuid4()),("furnace-melt-01","furnace-hold-01","furnace-homo-01")[i%3],
        base+timedelta(milliseconds=i),False,720+i%20) for i in range(600)]
    chunks=[rows[i:i+50] for i in range(0,600,50)]
    started=time.perf_counter()
    with TestClient(main.app) as api:
        def send(index_and_batch):
            index,batch=index_and_batch
            response=api.post("/api/telemetry/ingest/batch",json={"messages":batch},
                headers={"X-Gateway-Token":"demo-gateway-token"})
            return index,response
        with ThreadPoolExecutor(max_workers=6) as pool:
            futures=[pool.submit(send,item) for item in enumerate(chunks)]
            # Resolve every future independently; no one exception can skip siblings.
            results=[future.result() for future in futures]
    elapsed=time.perf_counter()-started
    assert len(results)==12
    for index,response in results:
        assert response.status_code==200
        body=response.json()
        assert body["accepted_count"]==50 and body["rejected_count"]==0
        performance=body["performance"]
        assert performance["sql_statements"]>=5
        for name in ("authentication_ms","pool_acquisition_ms","transaction_execution_ms","commit_ms"):
            assert isinstance(performance[name],(int,float)) and performance[name]>=0
    expected={row["message_id"] for row in rows}
    with Session() as db:
        telemetry=set(db.scalars(select(main.Telemetry.message_id).where(main.Telemetry.message_id.in_(expected))).all())
        receipts=set(db.scalars(select(main.TelemetryIngestionReceipt.message_id).where(
            main.TelemetryIngestionReceipt.message_id.in_(expected))).all())
        telemetry_count=db.scalar(select(func.count()).select_from(main.Telemetry).where(
            main.Telemetry.message_id.in_(expected)))
        receipt_count=db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
            main.TelemetryIngestionReceipt.message_id.in_(expected)))
    assert telemetry==receipts==expected
    assert telemetry_count==receipt_count==600
    emit_profile("PG_600_CONCURRENT_BURST",{"generated":600,"attempted_batches":12,"batch_size":50,
        "workers":6,"elapsed_seconds":round(elapsed,3),"acknowledged":600,
        "persisted_telemetry":len(telemetry),"persisted_receipts":len(receipts),"duplicate_db_records":0})


def test_postgresql_http_producer_preserves_schedule_and_measures_auth_roundtrips(pg_schema):
    import importlib.util
    from fastapi.testclient import TestClient
    runner_spec=importlib.util.spec_from_file_location("phase231_pg_http_runner",ROOT/"scripts/phase231_benchmark_runner.py")
    runner=importlib.util.module_from_spec(runner_spec)
    runner_spec.loader.exec_module(runner)
    run_bounded_normal_producer=runner.run_bounded_normal_producer
    send_batch_with_retry=runner.send_batch_with_retry
    main=pg_schema["main"]
    original_env=main.APP_ENV;original_persist=main.persist_batch_sync
    main.APP_ENV="cloud_test"
    def deliberately_slow_persist(messages):
        time.sleep(.08)  # slower than the .03s test sample interval
        return original_persist(messages)
    main.persist_batch_sync=deliberately_slow_persist
    run_id=uuid.uuid4().hex[:12]
    base=datetime.now(timezone.utc)+timedelta(hours=9)
    generated=[]
    headers={"X-Gateway-Token":"demo-gateway-token","X-Benchmark-Run-ID":run_id}
    class ApiClient:
        def post(self,_url,json,headers):
            return api.post("/api/telemetry/ingest/batch",json=json,headers=headers)
    try:
        with TestClient(main.app) as api:
            def factory(tick,scheduled,actual):
                stamp=base+timedelta(seconds=tick*.03)
                return [payload(str(uuid.uuid4()),machine,stamp,False,700+tick) for machine in
                    ("furnace-melt-01","furnace-hold-01","furnace-homo-01")]
            def send(index,rows):
                result=send_batch_with_retry(ApiClient(),"/batch",rows,headers,batch_index=index,
                    sleep_fn=lambda _delay: None,random_fn=lambda _a,_b:0.0)
                return result
            result=run_bounded_normal_producer(factory,send,duration_seconds=.12,interval_seconds=.03,
                max_workers=2,queue_capacity=4,drain_timeout_seconds=2,
                on_generated=lambda _i,rows,_scheduled,_actual:generated.extend(r["message_id"] for r in rows))
            assert result["generated_ticks"]==4 and len(generated)==12
            assert .11<=result["generation_window_seconds"]<.3
            assert result["delivery_window_seconds"]>result["generation_window_seconds"]
            assert not result["unsent_ids"]
            assert all(item["acknowledged_ids"]=={r["message_id"] for r in chunk}
                for item,chunk in zip(result["results"],result["generated_batches"]))
            assert all(item["server_metrics"]["authentication_sql_statements"]==[1.0]
                for item in result["results"])
            assert all(item["server_metrics"]["ingestion_sql_statements"]
                for item in result["results"])
            settlement=api.get("/api/telemetry/ingest/benchmark-settlement",
                params={"run_id":run_id,"expected_requests":4},headers={**headers,
                "Tenant-Id":"demo-tenant","Factory-Id":"demo-factory","Gateway-Id":"demo-gateway"})
            assert settlement.status_code==200
            assert settlement.json()["settled"] is True
            assert settlement.json()["started"]==settlement.json()["completed"]==4
            with pg_schema["session"]() as db:
                stored=set(db.scalars(select(main.Telemetry.message_id).where(
                    main.Telemetry.message_id.in_(generated))).all())
                receipts=set(db.scalars(select(main.TelemetryIngestionReceipt.message_id).where(
                    main.TelemetryIngestionReceipt.message_id.in_(generated))).all())
            assert stored==receipts==set(generated)
    finally:
        main.APP_ENV=original_env;main.persist_batch_sync=original_persist


def test_postgresql_session_rollback_and_pooled_connection_reuse(pg_schema):
    from sqlalchemy.exc import DBAPIError
    engine=create_engine(os.environ["ERPSON_PG_TEST_URL"],
        connect_args={"options":f"-csearch_path={pg_schema['schema']}"},pool_size=1,max_overflow=0)
    Session=sessionmaker(bind=engine,expire_on_commit=False)
    try:
        with Session() as db:
            try:
                db.execute(text("SELECT 1 / 0"))
                raise AssertionError("expected PostgreSQL statement failure")
            except DBAPIError:
                db.rollback()
            assert db.scalar(text("SELECT 1"))==1
            db.commit()
        with Session() as reused:
            assert reused.scalar(text("SELECT 1"))==1
    finally:
        engine.dispose()


def test_postgresql_pool_acquisition_and_advisory_lock_wait_are_measured(pg_schema):
    from concurrent.futures import ThreadPoolExecutor
    main=pg_schema["main"]
    url=os.environ["ERPSON_PG_TEST_URL"]
    engine=create_engine(url,connect_args={"options":f"-csearch_path={pg_schema['schema']}"},
                         pool_size=1,max_overflow=0,pool_timeout=3)
    PoolSession=sessionmaker(bind=engine,expire_on_commit=False)
    old_session=main.SessionLocal
    main.SessionLocal=PoolSession
    event.listen(engine,"before_cursor_execute",main._measure_ingest_sql_start)
    event.listen(engine,"after_cursor_execute",main._measure_ingest_sql_end)
    try:
        base=datetime.now(timezone.utc)+timedelta(hours=7)
        def persist_with_stats(row):
            stats={"sql_statements":0,"executemany_calls":0,"db_execute_ms":0.0,"db_transaction_ms":0.0}
            token=main._ingest_sql_stats.set(stats)
            try:
                result=main.persist_batch_sync([main.TelemetryIn.model_validate(row)])[0]
                return result,stats
            finally:
                main._ingest_sql_stats.reset(token)

        held=engine.connect()
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(persist_with_stats,payload(str(uuid.uuid4()),"furnace-melt-01",base))
            time.sleep(.15)
            held.close()
            outcome,pool_stats=future.result(timeout=5)
        assert outcome["accepted"] and pool_stats["pool_acquisition_ms"]>=100

        lock_conn=pg_schema["engine"].connect()
        lock_tx=lock_conn.begin()
        locked_row=payload(str(uuid.uuid4()),"furnace-hold-01",base+timedelta(seconds=1))
        key=f"message-id:{locked_row['message_id']}"
        lock_conn.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),{"key":key})
        lock_entered=__import__("threading").Event()
        def mark_lock_statement(_conn,_cursor,statement,_parameters,_context,_executemany):
            if "pg_advisory_xact_lock" in statement.lower():lock_entered.set()
        event.listen(engine,"before_cursor_execute",mark_lock_statement)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future=pool.submit(persist_with_stats,locked_row)
                saw_lock_query=lock_entered.wait(timeout=5)
                time.sleep(.15)
                lock_tx.commit();lock_conn.close()
                outcome,lock_stats=future.result(timeout=5)
        finally:
            if lock_conn.closed is False:
                lock_tx.rollback();lock_conn.close()
            event.remove(engine,"before_cursor_execute",mark_lock_statement)
        assert saw_lock_query and outcome["accepted"] and lock_stats["advisory_lock_wait_ms"]>=100
        emit_profile("PG_POOL_AND_LOCK_WAIT",{"pool_acquisition_ms":round(pool_stats["pool_acquisition_ms"],2),
            "advisory_lock_wait_ms":round(lock_stats["advisory_lock_wait_ms"],2),
            "transaction_execution_ms":round(lock_stats["transaction_execution_ms"],2),
            "commit_ms":round(lock_stats["commit_ms"],2)})
    finally:
        main.SessionLocal=old_session
        event.remove(engine,"before_cursor_execute",main._measure_ingest_sql_start)
        event.remove(engine,"after_cursor_execute",main._measure_ingest_sql_end)
        engine.dispose()


def test_postgresql_lock_timeout_returns_safe_http_diagnostic_and_rolls_back(pg_schema,caplog):
    import logging
    from fastapi.testclient import TestClient
    main=pg_schema["main"]
    url=os.environ["ERPSON_PG_TEST_URL"]
    schema=pg_schema["schema"]
    engine=create_engine(url,connect_args={"options":f"-csearch_path={schema} -c lock_timeout=100ms"})
    Session=sessionmaker(bind=engine,expire_on_commit=False)
    old_session=main.SessionLocal;main.SessionLocal=Session
    row=payload(str(uuid.uuid4()),"furnace-melt-01",datetime.now(timezone.utc)+timedelta(hours=10))
    held=pg_schema["engine"].connect();tx=held.begin()
    lock_key=f"message-id:{row['message_id']}"
    held.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),{"key":lock_key})
    caplog.set_level(logging.ERROR,logger="erp.telemetry.ingestion")
    try:
        with TestClient(main.app) as api:
            response=api.post("/api/telemetry/ingest/batch",json={"messages":[row]},
                headers={"X-Gateway-Token":"demo-gateway-token"})
    finally:
        tx.rollback();held.close();main.SessionLocal=old_session;engine.dispose()
    assert response.status_code==500
    detail=response.json()["detail"]
    assert detail["message"]=="Telemetry ingestion failed"
    assert detail["error_category"]=="lock_timeout"
    assert detail["failure_stage"]=="advisory_lock" and detail["sqlstate"]=="55P03"
    assert isinstance(detail["duration_ms"],(int,float))
    rendered="\n".join(record.message for record in caplog.records)
    assert "lock_timeout" in rendered and "55P03" in rendered
    assert row["message_id"] not in rendered and "temperature_actual" not in rendered


def test_postgresql_deadlock_is_reported_safely_over_http(pg_schema,caplog,monkeypatch):
    import logging
    from fastapi.testclient import TestClient
    main=pg_schema["main"]
    Session=pg_schema["session"]
    rendezvous=threading.Barrier(2,timeout=5)
    keys=("phase231-deadlock-a","phase231-deadlock-b")
    def deadlocking_persist(payloads):
        machine=payloads[0].machine_id
        index=0 if machine=="furnace-melt-01" else 1
        first,second=(keys[index],keys[1-index])
        with Session() as db:
            db.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),{"key":first})
            rendezvous.wait()
            db.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),{"key":second})
        return [{"message_id":str(payloads[0].message_id),"accepted":True,"duplicate":False,"status":"inserted"}]
    monkeypatch.setattr(main,"persist_batch_sync",deadlocking_persist)
    caplog.set_level(logging.ERROR,logger="erp.telemetry.ingestion")
    base=datetime.now(timezone.utc)+timedelta(hours=11)
    rows=[payload(str(uuid.uuid4()),machine,base+timedelta(seconds=i))
        for i,machine in enumerate(("furnace-melt-01","furnace-hold-01"))]
    with TestClient(main.app) as api:
        with ThreadPoolExecutor(max_workers=2) as workers:
            responses=list(workers.map(lambda row:api.post("/api/telemetry/ingest/batch",
                json={"messages":[row]},headers={"X-Gateway-Token":"demo-gateway-token"}),rows))
    assert sorted(response.status_code for response in responses)==[200,500]
    failure=next(response for response in responses if response.status_code==500)
    assert failure.json()["detail"]["error_category"]=="deadlock"
    assert failure.json()["detail"]["sqlstate"]=="40P01"
    rendered="\n".join(record.message for record in caplog.records)
    assert "deadlock" in rendered and "40P01" in rendered
    assert all(row["message_id"] not in rendered for row in rows)
    assert "temperature_actual" not in rendered


def test_postgresql_10min_normal_load_and_10msg_per_second_capacity(pg_schema):
    if os.getenv("ERPSON_PG_TEST_LOAD")!="1":pytest.skip("Set ERPSON_PG_TEST_LOAD=1 for the opt-in ten-minute PostgreSQL load run")
    from fastapi.testclient import TestClient
    main=pg_schema["main"];Session=pg_schema["session"]
    normal_ids=[];normal_latencies=[];normal_started=time.monotonic();duration=600.0;interval=2.0
    base=datetime.now(timezone.utc)+timedelta(hours=8)
    with TestClient(main.app) as api:
        tick=0;next_tick=normal_started
        while next_tick<normal_started+duration:
            stamp=base+timedelta(seconds=tick*interval)
            rows=[payload(str(uuid.uuid4()),machine,stamp,False,700+tick%30) for machine in
                ("furnace-melt-01","furnace-hold-01","furnace-homo-01")]
            started=time.perf_counter()
            response=api.post("/api/telemetry/ingest/batch",json={"messages":rows},
                headers={"X-Gateway-Token":"demo-gateway-token"})
            normal_latencies.append((time.perf_counter()-started)*1000)
            assert response.status_code==200 and response.json()["accepted_count"]==3
            normal_ids.extend(row["message_id"] for row in rows)
            tick+=1;next_tick=normal_started+tick*interval
            remaining=next_tick-time.monotonic()
            if remaining>0:time.sleep(remaining)
    normal_elapsed=time.monotonic()-normal_started
    assert normal_elapsed>=duration and len(normal_ids)>=897

    # Separate bounded concurrent capacity probe, not mixed with the paced normal-load rate.
    burst_base=base+timedelta(hours=1);burst_rows=[payload(str(uuid.uuid4()),
        ("furnace-melt-01","furnace-hold-01","furnace-homo-01")[i%3],
        burst_base+timedelta(milliseconds=i),False,720+i%20) for i in range(600)]
    burst_batches=[burst_rows[i:i+50] for i in range(0,len(burst_rows),50)]
    burst_started=time.perf_counter()
    with TestClient(main.app) as api:
        def send(rows):return api.post("/api/telemetry/ingest/batch",json={"messages":rows},
            headers={"X-Gateway-Token":"demo-gateway-token"})
        with ThreadPoolExecutor(max_workers=6) as pool:responses=list(pool.map(send,burst_batches))
    burst_elapsed=time.perf_counter()-burst_started
    assert all(r.status_code==200 and r.json()["accepted_count"]==len(batch)
        for r,batch in zip(responses,burst_batches))
    burst_rate=len(burst_rows)/burst_elapsed
    assert burst_rate>=10
    all_ids=set(normal_ids+[row["message_id"] for row in burst_rows])
    with Session() as db:
        stored=set(db.scalars(select(main.Telemetry.message_id).where(main.Telemetry.message_id.in_(all_ids))).all())
        receipts=set(db.scalars(select(main.TelemetryIngestionReceipt.message_id).where(
            main.TelemetryIngestionReceipt.message_id.in_(all_ids))).all())
    assert stored==all_ids and receipts==all_ids
    ordered=sorted(normal_latencies)
    emit_profile("PG_10MIN_LOAD",{"duration_seconds":round(normal_elapsed,1),"normal_sample_interval_seconds":interval,
        "virtual_machines":3,"normal_generated":len(normal_ids),"normal_accepted":len(normal_ids),
        "normal_message_rate":round(len(normal_ids)/normal_elapsed,3),"api_ack_ms_p50":round(ordered[int((len(ordered)-1)*.5)],2),
        "api_ack_ms_p95":round(ordered[int((len(ordered)-1)*.95)],2),"api_ack_ms_max":round(max(ordered),2),
        "burst_generated":len(burst_rows),"burst_elapsed_seconds":round(burst_elapsed,3),
        "burst_messages_per_second":round(burst_rate,2),"unique_message_id_sets_equal":True,
        "missing_ids":0,"duplicates":0,"retries":0,"rejected":0,
        "scope":"in-process FastAPI + disposable PostgreSQL; no real browser/network; not Supabase RTT"})


def test_postgresql_artificial_50_150_250ms_per_statement_profiles(pg_schema):
    main=pg_schema["main"];measurements=[]
    original_env,original_rtt=main.APP_ENV,main._test_db_rtt_ms
    try:
        for delay in (50,150,250):
            main.APP_ENV="benchmark";main._test_db_rtt_ms=delay
            os.environ["APP_ENV"]="benchmark";os.environ["ERPSON_TEST_DB_RTT_MS"]=str(delay)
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
        emit_profile("ARTIFICIAL_DB_DELAY_PROFILE",measurements)
    finally:
        main._test_db_rtt_ms=original_rtt;main.APP_ENV=original_env
        if os.getenv("APP_ENV")=="benchmark":os.environ.pop("APP_ENV",None)
        os.environ.pop("ERPSON_TEST_DB_RTT_MS",None)


def _seed_cloud_gateway_scope(Session, main):
    import hashlib
    suffix = uuid.uuid4().hex[:10]
    tenant_id = f"diag-tenant-{suffix}"
    factory_id = f"diag-factory-{suffix}"
    gateway_id = f"diag-gateway-{suffix}"
    machine_ids = tuple(f"diag-machine-{suffix}-{index}" for index in range(3))
    token = f"synthetic-diagnostic-token-{suffix}"
    with Session() as db:
        db.add(main.Tenant(id=tenant_id, name="Diagnostic-only synthetic tenant", slug=tenant_id))
        db.flush()
        db.add(main.Factory(id=factory_id, tenant_id=tenant_id, name="Diagnostic-only synthetic factory"))
        db.flush()
        db.add(main.Gateway(id=gateway_id, tenant_id=tenant_id, factory_id=factory_id,
            name="Diagnostic-only synthetic gateway", credential_hash=hashlib.sha256(token.encode()).hexdigest()))
        db.flush()
        db.add_all([main.Machine(id=machine_id, tenant_id=tenant_id, factory_id=factory_id,
            gateway_id=gateway_id, name=f"Synthetic machine {index}", machine_type="diagnostic_fixture")
            for index, machine_id in enumerate(machine_ids)])
        db.commit()
    return tenant_id, factory_id, gateway_id, machine_ids, token


@pytest.mark.parametrize("workers", (1, 2, 4, 6))
def test_postgresql_http_burst_600_with_bounded_pool_and_worker_profiles(pg_schema, workers):
    """Separate CI diagnostics; the cloud six-worker acceptance profile remains unchanged."""
    from concurrent.futures import ThreadPoolExecutor
    from fastapi.testclient import TestClient
    from sqlalchemy import delete
    from sqlalchemy.orm import sessionmaker
    from backend.app.database import instrument_pool
    from backend.app import database_diagnostics

    main = pg_schema["main"]
    schema = pg_schema["schema"]
    url = os.environ["ERPSON_PG_TEST_URL"]
    pool_engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}", "connect_timeout": 5},
        pool_size=2, max_overflow=0, pool_timeout=20, pool_pre_ping=True, pool_recycle=1800,
        pool_reset_on_return="rollback")
    Session = sessionmaker(bind=pool_engine, expire_on_commit=False)
    instrument_pool(pool_engine, pool_size=2, max_overflow=0, pool_timeout=20, connect_timeout=5)
    event.listen(pool_engine, "before_cursor_execute", main._measure_ingest_sql_start)
    event.listen(pool_engine, "after_cursor_execute", main._measure_ingest_sql_end)
    old_session, old_env = main.SessionLocal, main.APP_ENV
    tenant_id, factory_id, gateway_id, machine_ids, token = _seed_cloud_gateway_scope(Session, main)
    main.SessionLocal = Session
    main.APP_ENV = "cloud_test"
    run_id = uuid.uuid4().hex[:12]
    base = datetime.now(timezone.utc)
    rows = [{
        "schema_version": 1, "message_id": str(uuid.uuid4()), "tenant_id": tenant_id,
        "factory_id": factory_id, "gateway_id": gateway_id, "machine_id": machine_ids[i % 3],
        "timestamp": (base + timedelta(milliseconds=i)).isoformat(),
        "gateway_received_at": base.isoformat(), "source": "simulation", "quality": "GOOD",
        "values": {"temperature_actual": 700 + (i % 10)},
    } for i in range(600)]
    chunks = [rows[i:i + 50] for i in range(0, len(rows), 50)]
    headers = {"X-Gateway-Token": token, "X-Benchmark-Run-ID": run_id}
    started = time.perf_counter()
    try:
        with TestClient(main.app) as api:
            def send(chunk):
                return api.post("/api/telemetry/ingest/batch", json={"messages": chunk}, headers=headers)
            with ThreadPoolExecutor(max_workers=workers) as executor:
                responses = list(executor.map(send, chunks))
            assert len(responses) == 12
            failures = [{"status": response.status_code, "detail": response.text[:500]}
                for response in responses if response.status_code != 200]
            if failures:
                raise AssertionError("Burst request responses were not all successful: " + json.dumps(failures, sort_keys=True))
            response_rows = [item for response in responses for item in response.json()["results"]]
            assert len(response_rows) == 600
            assert all(item["accepted"] for item in response_rows)
            assert len({item["message_id"] for item in response_rows}) == 600

            settlement = api.get("/api/telemetry/ingest/benchmark-settlement",
                params={"run_id": run_id, "expected_requests": 12}, headers={**headers,
                    "Tenant-Id": tenant_id, "Factory-Id": factory_id, "Gateway-Id": gateway_id})
            if settlement.status_code != 200:
                raise AssertionError(f"Settlement endpoint status={settlement.status_code}, detail={settlement.text[:500]}")
            assert settlement.json()["settled"] is True
            assert settlement.json()["started"] == settlement.json()["completed"] == 12
            assert settlement.json()["active"] == 0

        generated_ids = [row["message_id"] for row in rows]
        with Session() as db:
            telemetry_ids = set(db.scalars(select(main.Telemetry.message_id).where(
                main.Telemetry.tenant_id == tenant_id, main.Telemetry.factory_id == factory_id,
                main.Telemetry.gateway_id == gateway_id, main.Telemetry.message_id.in_(generated_ids))).all())
            receipt_ids = set(db.scalars(select(main.TelemetryIngestionReceipt.message_id).where(
                main.TelemetryIngestionReceipt.tenant_id == tenant_id,
                main.TelemetryIngestionReceipt.factory_id == factory_id,
                main.TelemetryIngestionReceipt.gateway_id == gateway_id,
                main.TelemetryIngestionReceipt.message_id.in_(generated_ids))).all())
            assert telemetry_ids == receipt_ids == set(generated_ids)
            assert db.scalar(select(func.count()).select_from(main.Telemetry).where(
                main.Telemetry.message_id.in_(generated_ids))) == 600
            assert db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
                main.TelemetryIngestionReceipt.message_id.in_(generated_ids))) == 600
            # Explicitly scoped cleanup: these generated IDs and this synthetic gateway only.
            db.execute(delete(main.Telemetry).where(main.Telemetry.tenant_id == tenant_id,
                main.Telemetry.factory_id == factory_id, main.Telemetry.gateway_id == gateway_id,
                main.Telemetry.message_id.in_(generated_ids)))
            db.execute(delete(main.TelemetryIngestionReceipt).where(
                main.TelemetryIngestionReceipt.tenant_id == tenant_id,
                main.TelemetryIngestionReceipt.factory_id == factory_id,
                main.TelemetryIngestionReceipt.gateway_id == gateway_id,
                main.TelemetryIngestionReceipt.message_id.in_(generated_ids)))
            db.execute(delete(main.MachineLatestValue).where(main.MachineLatestValue.tenant_id == tenant_id,
                main.MachineLatestValue.factory_id == factory_id, main.MachineLatestValue.gateway_id == gateway_id,
                main.MachineLatestValue.machine_id.in_(machine_ids)))
            db.commit()
            assert db.scalar(select(func.count()).select_from(main.Telemetry).where(
                main.Telemetry.tenant_id == tenant_id, main.Telemetry.gateway_id == gateway_id,
                main.Telemetry.message_id.in_(generated_ids))) == 0
            assert db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
                main.Telemetry.tenant_id == tenant_id, main.Telemetry.gateway_id == gateway_id,
                main.Telemetry.message_id.in_(generated_ids))) == 0
        assert pool_engine.pool.checkedout() == 0
        assert pool_engine.pool.size() == 2
        profile = database_diagnostics.pool_snapshot(pool_engine.pool, 2, 0, 20, 5)
        emit_profile("PG_HTTP_BURST_POOL_DIAGNOSTIC", {
            "profile_only": True, "generated": 600, "attempted_batches": 12,
            "batch_size": 50, "workers": workers, "configured_pool_size": 2,
            "configured_max_overflow": 0, "checked_out_after_settlement_and_cleanup": pool_engine.pool.checkedout(),
            "duration_seconds": round(time.perf_counter() - started, 3),
            "new_connection_count": profile["new_connection_count"],
            "invalidated_connection_count": profile["invalidated_connection_count"],
        })
    finally:
        main.SessionLocal, main.APP_ENV = old_session, old_env
        event.remove(pool_engine, "before_cursor_execute", main._measure_ingest_sql_start)
        event.remove(pool_engine, "after_cursor_execute", main._measure_ingest_sql_end)
        pool_engine.dispose()


def test_postgresql_bounded_pool_timeout_and_stale_connection_recovery(pg_schema):
    from concurrent.futures import ThreadPoolExecutor
    from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError
    from backend.app.database import instrument_pool
    from backend.app import database_diagnostics

    schema = pg_schema["schema"]
    url = os.environ["ERPSON_PG_TEST_URL"]
    engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}", "connect_timeout": 5},
        pool_size=1, max_overflow=0, pool_timeout=.15, pool_pre_ping=True, pool_recycle=1800,
        pool_reset_on_return="rollback")
    instrument_pool(engine, pool_size=1, max_overflow=0, pool_timeout=.15, connect_timeout=5)
    try:
        held = engine.connect()
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(engine.connect)
            with pytest.raises(SQLAlchemyTimeoutError):
                future.result(timeout=2)
        held.close()
        assert engine.pool.checkedout() == 0

        with engine.connect() as connection:
            backend_pid = connection.scalar(text("SELECT pg_backend_pid()"))
        with pg_schema["engine"].connect() as admin:
            assert admin.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": backend_pid}) is True
        with engine.connect() as recovered:
            assert recovered.scalar(text("SELECT 1")) == 1
        assert engine.pool.checkedout() == 0
        assert engine.pool.size() == 1
        profile = database_diagnostics.pool_snapshot(engine.pool, 1, 0, .15, 5)
        assert profile["invalidated_connection_count"] >= 1
        assert profile["connection_invalidated"] is True
        emit_profile("PG_POOL_STALE_RECOVERY", {
            "pool_size": 1, "max_overflow": 0, "timeout_seconds": .15,
            "checkout_timeout_observed": True, "stale_connection_recovered": True,
            "invalidated_connections": profile["invalidated_connection_count"],
            "checked_out_after_recovery": engine.pool.checkedout(),
        })
    finally:
        engine.dispose()
