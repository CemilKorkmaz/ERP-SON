import asyncio, time, uuid
from datetime import datetime, timezone, timedelta
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException
from fastapi.testclient import TestClient
from backend.app.auth import UserContext, _cloud_context, jwks
from backend.app.database import SessionLocal
from backend.app.main import TelemetryIn, app, persist, persist_sync, require_aal2
from backend.app.models import Profile, Role, TenantMembership, FactoryAccess, MachineLatestValue, AlarmEvent, TelemetryIngestionReceipt

client=TestClient(app)

def make_payload(machine='other-furnace-01',tenant='other-demo-tenant',factory='other-demo-factory',gateway='other-demo-gateway',**changes):
    body={'schema_version':1,'message_id':str(uuid.uuid4()),'tenant_id':tenant,'factory_id':factory,
        'gateway_id':gateway,'machine_id':machine,'timestamp':datetime.now(timezone.utc).isoformat(),
        'gateway_received_at':datetime.now(timezone.utc).isoformat(),'source':'simulation',
        'quality':'GOOD','values':{'temperature_actual':501.0,'temperature_target':650.0,'alarm_active':False}}
    body.update(changes); return TelemetryIn.model_validate(body)

def test_backend_privileged_actions_require_aal2_in_cloud(monkeypatch):
    import backend.app.main as main
    monkeypatch.setattr(main,'APP_ENV','production')
    low=UserContext('user-id','admin@example.invalid',{'tenant':frozenset({'tenant_admin'})},
        {'tenant':frozenset({'factory'})},False,'aal1')
    with pytest.raises(HTTPException) as denied: require_aal2(low)
    assert denied.value.status_code==403
    high=UserContext('user-id','admin@example.invalid',{'tenant':frozenset({'tenant_admin'})},
        {'tenant':frozenset({'factory'})},False,'aal2')
    require_aal2(high)

def test_unauthenticated_and_invalid_demo_gateway_credentials_are_rejected():
    assert client.get('/api/machines').status_code==401
    response=client.post('/api/telemetry/ingest',json=make_payload().model_dump(mode='json'),headers={'X-Gateway-Token':'wrong'})
    assert response.status_code==401

def test_receipt_idempotency_binds_message_to_identity_and_payload():
    original=make_payload(machine='furnace-melt-01',tenant='demo-tenant',factory='demo-factory',gateway='demo-gateway')
    assert persist_sync(original) is True
    assert persist_sync(original) is False
    altered=original.model_copy(update={'values':{'temperature_actual':999}})
    with pytest.raises(ValueError,match='different identity or payload'):
        persist_sync(altered)
    cross_tenant=original.model_copy(update={'tenant_id':'other-demo-tenant','factory_id':'other-demo-factory',
        'gateway_id':'other-demo-gateway','machine_id':'other-furnace-01'})
    with pytest.raises(ValueError,match='different identity or payload'):
        persist_sync(cross_tenant)
    legacy=make_payload(machine='furnace-melt-01',tenant='demo-tenant',factory='demo-factory',gateway='demo-gateway')
    with SessionLocal() as db:
        db.add(TelemetryIngestionReceipt(message_id=str(legacy.message_id),tenant_id=legacy.tenant_id,
            factory_id=legacy.factory_id,gateway_id=legacy.gateway_id,payload_hash='0'*64,disposition='legacy-unverified'))
        db.commit()
    try:
        with pytest.raises(ValueError,match='different identity or payload'):
            persist_sync(legacy)
    finally:
        with SessionLocal() as db:
            db.delete(db.get(TelemetryIngestionReceipt,str(legacy.message_id))); db.commit()

def test_gateway_cannot_ingest_machine_assigned_to_another_tenant():
    mismatched=make_payload(machine='furnace-melt-01',tenant='other-demo-tenant',
        factory='other-demo-factory',gateway='other-demo-gateway')
    with pytest.raises(ValueError,match='do not match'):
        persist_sync(mismatched)

def test_two_demo_tenants_are_isolated_in_rest_and_history():
    asyncio.run(persist(make_payload()))
    own=client.get('/api/machines',headers={'Authorization':'Bearer demo-viewer-token'})
    other=client.get('/api/machines',headers={'Authorization':'Bearer demo-other-viewer-token'})
    assert own.status_code==200 and all(x['tenant_id']=='demo-tenant' for x in own.json())
    assert other.status_code==200 and all(x['tenant_id']=='other-demo-tenant' for x in other.json())
    denied=client.get('/api/telemetry/history',params={'machine_id':'other-furnace-01'},headers={'Authorization':'Bearer demo-viewer-token'})
    assert denied.status_code==404

def test_out_of_order_telemetry_does_not_replace_latest_snapshot_or_reopen_old_alarm():
    now=datetime.now(timezone.utc)
    new=make_payload(machine='furnace-melt-01',tenant='demo-tenant',factory='demo-factory',gateway='demo-gateway',
        timestamp=now.isoformat(),values={'temperature_actual':740,'temperature_target':750,'alarm_active':False})
    old=make_payload(machine='furnace-melt-01',tenant='demo-tenant',factory='demo-factory',gateway='demo-gateway',
        timestamp=(now-timedelta(minutes=1)).isoformat(),values={'temperature_actual':5,'temperature_target':750,'alarm_active':True})
    asyncio.run(persist(new)); asyncio.run(persist(old))
    with SessionLocal() as db:
        latest=db.get(MachineLatestValue,('demo-tenant','furnace-melt-01'))
        assert latest.values_json['temperature_actual']==740
        assert not db.query(AlarmEvent).filter_by(tenant_id='demo-tenant',machine_id='furnace-melt-01',status='active').count()

def test_alarm_edges_are_persistent_and_ack_is_not_reset():
    body=make_payload(machine='furnace-melt-01',tenant='demo-tenant',factory='demo-factory',gateway='demo-gateway',
        values={'alarm_active':True})
    asyncio.run(persist(body)); asyncio.run(persist(make_payload(machine='furnace-melt-01',tenant='demo-tenant',factory='demo-factory',gateway='demo-gateway',values={'alarm_active':True})))
    active=client.get('/api/alarms',headers={'Authorization':'Bearer demo-viewer-token'}).json()
    matches=[a for a in active if a['machine_id']=='furnace-melt-01' and a['alarm_code']=='alarm_active']
    assert len(matches)==1 and matches[0]['status']=='active'
    ack=client.post(f"/api/alarms/{matches[0]['id']}/acknowledge",headers={'Authorization':'Bearer demo-admin-token'})
    assert ack.status_code==201 and ack.json()['machine_alarm_reset'] is False
    ended=make_payload(machine='furnace-melt-01',tenant='demo-tenant',factory='demo-factory',gateway='demo-gateway',values={'alarm_active':False})
    asyncio.run(persist(ended))
    with SessionLocal() as db:
        row=db.get(AlarmEvent,matches[0]['id']); assert row.status=='ended' and row.ended_at is not None

def test_supabase_jwt_signature_issuer_audience_expiry_and_membership(monkeypatch):
    private=rsa.generate_private_key(public_exponent=65537,key_size=2048); public=private.public_key()
    subject=str(uuid.uuid4())
    with SessionLocal() as db:
        profile=Profile(id=subject,email='phase2-test@example.invalid')
        role=db.query(Role).filter_by(tenant_id='demo-tenant',code='viewer').one()
        db.add(profile); db.flush()
        db.add(TenantMembership(tenant_id='demo-tenant',user_id=subject,role_id=role.id,status='active')); db.flush()
        db.add(FactoryAccess(tenant_id='demo-tenant',factory_id='demo-factory',user_id=subject,role_id=role.id)); db.commit()
    async def key_for(_kid): return public
    monkeypatch.setattr(jwks,'key_for',key_for)
    monkeypatch.setenv('SUPABASE_JWT_ISSUER','https://example.invalid/auth/v1')
    monkeypatch.setenv('SUPABASE_JWT_AUDIENCE','authenticated')
    claims={'sub':subject,'iss':'https://example.invalid/auth/v1','aud':'authenticated','iat':int(time.time()),'exp':int(time.time())+300,'email':'phase2-test@example.invalid','aal':'aal2'}
    token=jwt.encode(claims,private,algorithm='RS256',headers={'kid':'test-key'})
    context=asyncio.run(_cloud_context(token))
    assert context.tenant_ids=={'demo-tenant'} and context.can_access_factory('demo-tenant','demo-factory')
    assert context.assurance_level=='aal2'
    bad=jwt.encode({**claims,'aud':'unauthorized'},private,algorithm='RS256',headers={'kid':'test-key'})
    with pytest.raises(Exception): asyncio.run(_cloud_context(bad))
    expired=jwt.encode({**claims,'exp':int(time.time())-30},private,algorithm='RS256',headers={'kid':'test-key'})
    with pytest.raises(HTTPException): asyncio.run(_cloud_context(expired))
    parts=token.split('.'); signature=parts[2]
    tampered='.'.join([parts[0],parts[1],('A' if signature[0]!='A' else 'B')+signature[1:]])
    with pytest.raises(HTTPException): asyncio.run(_cloud_context(tampered))
