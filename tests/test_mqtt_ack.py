import json
from types import SimpleNamespace
from gateway.core import MqttDelivery

class MemoryStore:
    def __init__(self): self.deleted=[]
    def acknowledged(self,message_id): self.deleted.append(message_id)

def test_mqtt_queue_deletes_only_on_application_ack_topic():
    delivery=MqttDelivery.__new__(MqttDelivery)
    delivery.store=MemoryStore(); delivery.ack_topic='v1/t/f/g/ingestion-ack'
    body=json.dumps({'accepted':True,'message_id':'stable-message-id'}).encode()
    delivery._on_message(None,None,SimpleNamespace(topic='v1/other/f/g/ingestion-ack',payload=body))
    assert delivery.store.deleted==[]
    delivery._on_message(None,None,SimpleNamespace(topic=delivery.ack_topic,payload=body))
    assert delivery.store.deleted==['stable-message-id']
