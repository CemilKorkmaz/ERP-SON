import json
from types import SimpleNamespace
from gateway.core import MqttDelivery, _ack_signature

class MemoryStore:
    def __init__(self): self.pending_ids={'stable-message-id'}; self.deleted=[]
    def acknowledged(self,message_id): self.deleted.append(message_id); self.pending_ids.discard(message_id)
    def contains(self,message_id): return message_id in self.pending_ids

def make_delivery():
    delivery=MqttDelivery.__new__(MqttDelivery)
    delivery.store=MemoryStore(); delivery.topic_prefix='v1/t/f/g'
    delivery.ack_topic=delivery.topic_prefix+'/ingestion-ack'
    delivery.ack_secret='unit-test-ack-secret-at-least-32-characters'
    return delivery

def make_ack(delivery,**overrides):
    body={'accepted':True,'duplicate':False,'message_id':'stable-message-id',
        'tenant_id':'t','factory_id':'f','gateway_id':'g'}
    body.update(overrides)
    body['signature']=_ack_signature(delivery.ack_secret,body)
    return body

def test_gateway_requires_matching_topic_identity_pending_id_and_signed_ack():
    delivery=make_delivery()
    valid=make_ack(delivery)
    delivery._on_message(None,None,SimpleNamespace(topic='v1/other/f/g/ingestion-ack',payload=json.dumps(valid).encode()))
    assert delivery.store.deleted==[]
    wrong_identity=make_ack(delivery,gateway_id='attacker-gateway')
    delivery._on_message(None,None,SimpleNamespace(topic=delivery.ack_topic,payload=json.dumps(wrong_identity).encode()))
    assert delivery.store.deleted==[]
    tampered={**valid,'signature':'0'*64}
    delivery._on_message(None,None,SimpleNamespace(topic=delivery.ack_topic,payload=json.dumps(tampered).encode()))
    assert delivery.store.deleted==[]
    unknown=make_ack(delivery,message_id='not-in-local-queue')
    delivery._on_message(None,None,SimpleNamespace(topic=delivery.ack_topic,payload=json.dumps(unknown).encode()))
    assert delivery.store.deleted==[]
    delivery._on_message(None,None,SimpleNamespace(topic=delivery.ack_topic,payload=json.dumps(valid).encode()))
    assert delivery.store.deleted==['stable-message-id']
