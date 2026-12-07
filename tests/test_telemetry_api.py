import uuid
from fastapi.testclient import TestClient
from backend.app.main import app, SessionLocal, Telemetry
from sqlalchemy import select

client = TestClient(app)

def payload(**overrides):
    body = {"schema_version":1,"message_id":str(uuid.uuid4()),"tenant_id":"demo-tenant",
            "factory_id":"demo-factory","gateway_id":"demo-gateway","machine_id":"furnace-melt-01",
            "timestamp":"2026-01-01T10:30:00Z","source":"simulation",
            "values":{"temperature_actual":735.4,"temperature_target":750,"alarm_active":False},"quality":"GOOD"}
    body.update(overrides); return body

def test_health_and_gateway_ingestion_are_real_api_calls():
    assert client.get('/health').json()['status']=='ok'
    result=client.post('/api/telemetry/ingest',json=payload(),headers={'X-Gateway-Token':'demo-gateway-token'})
    assert result.status_code==200 and result.json()['accepted'] is True

def test_idempotent_retry_does_not_duplicate_row():
    item=payload()
    headers={'X-Gateway-Token':'demo-gateway-token'}
    assert client.post('/api/telemetry/ingest',json=item,headers=headers).json()['duplicate'] is False
    assert client.post('/api/telemetry/ingest',json=item,headers=headers).json()['duplicate'] is True
    with SessionLocal() as db:
        assert len(db.scalars(select(Telemetry).where(Telemetry.message_id==item['message_id'])).all())==1

def test_gateway_identity_is_bound_to_credential():
    item=payload(tenant_id='other-tenant')
    result=client.post('/api/telemetry/ingest',json=item,headers={'X-Gateway-Token':'demo-gateway-token'})
    assert result.status_code==401

def test_naive_timestamp_is_rejected():
    item=payload(timestamp='2026-01-01T10:30:00')
    result=client.post('/api/telemetry/ingest',json=item,headers={'X-Gateway-Token':'demo-gateway-token'})
    assert result.status_code==422

def test_websocket_receives_durable_telemetry():
    item=payload()
    with TestClient(app) as persistent_client:
        with persistent_client.websocket_connect('/api/ws/telemetry?token=demo-viewer-token') as ws:
            result=persistent_client.post('/api/telemetry/ingest',json=item,headers={'X-Gateway-Token':'demo-gateway-token'})
            assert result.status_code==200
            message=ws.receive_json()
            assert message['type']=='telemetry'
            assert message['data']['message_id']==item['message_id']

def test_tenant_scoped_read_and_authentication():
    item=payload()
    client.post('/api/telemetry/ingest',json=item,headers={'X-Gateway-Token':'demo-gateway-token'})
    assert client.get('/api/machines').status_code==401
    result=client.get('/api/telemetry/history',params={'machine_id':'furnace-melt-01'},headers={'Authorization':'Bearer demo-viewer-token'})
    assert result.status_code==200
    assert all(x['tenant_id']=='demo-tenant' for x in result.json())
