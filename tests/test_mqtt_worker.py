import json
from datetime import datetime, timezone
from types import SimpleNamespace
import backend.worker as worker

class FakeMqttClient:
    def __init__(self): self.published=[]
    def publish(self,topic,payload,qos): self.published.append((topic,json.loads(payload),qos))

def test_worker_publishes_application_ack_only_after_sync_persist(monkeypatch):
    durable=[]
    monkeypatch.setattr(worker,'persist_sync',lambda payload: durable.append(str(payload.message_id)) or True)
    client=FakeMqttClient()
    body={'schema_version':1,'message_id':'6862c095-3fb5-4ca5-86da-87b6a3ccbe62','tenant_id':'demo-tenant',
        'factory_id':'demo-factory','gateway_id':'demo-gateway','machine_id':'furnace-melt-01',
        'timestamp':datetime.now(timezone.utc).isoformat(),'source':'simulation','quality':'GOOD',
        'values':{'temperature_actual':700}}
    message=SimpleNamespace(topic='v1/demo-tenant/demo-factory/demo-gateway/telemetry',payload=json.dumps(body).encode())
    worker.on_message(client,None,message)
    assert durable==[body['message_id']]
    assert client.published==[('v1/demo-tenant/demo-factory/demo-gateway/ingestion-ack',
        {'accepted':True,'duplicate':False,'message_id':body['message_id']},1)]

def test_worker_rejects_topic_payload_identity_mismatch():
    client=FakeMqttClient()
    body={'tenant_id':'other-demo-tenant','factory_id':'other-demo-factory','gateway_id':'other-demo-gateway'}
    message=SimpleNamespace(topic='v1/demo-tenant/demo-factory/demo-gateway/telemetry',payload=json.dumps(body).encode())
    worker.on_message(client,None,message)
    assert client.published==[]
