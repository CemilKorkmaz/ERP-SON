import asyncio, json, socket
from gateway.core import StoreAndForward, poll_opcua
from simulator.server import FactorySimulator

def test_store_forward_survives_restart_and_requires_ack(tmp_path):
    path=str(tmp_path/'queue.sqlite3')
    payload={'message_id':'stable-id','values':{'temperature_actual':501.2}}
    store=StoreAndForward(path)
    store.enqueue(payload); store.enqueue(payload)
    assert store.count()==1
    store.close()
    reopened=StoreAndForward(path)
    assert reopened.pending()[0][0]=='stable-id'
    assert reopened.count()==1
    reopened.acknowledged('stable-id')
    assert reopened.count()==0
    reopened.close()

def test_simulator_model_and_gateway_opcua_poll(tmp_path):
    async def scenario():
        with socket.socket() as s:
            s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
        endpoint=f'opc.tcp://127.0.0.1:{port}/freeopcua/server/'
        sim=FactorySimulator(seed=21); store=StoreAndForward(str(tmp_path/'opc-queue.sqlite3'))
        await sim.start(endpoint)
        task=None
        try:
            before=sim.machines[0].actual
            await sim.step(2)
            assert sim.machines[0].actual>before
            machine=sim.machines[0]
            config={'endpoint':endpoint,'tenant_id':'demo-tenant','factory_id':'demo-factory','gateway_id':'demo-gateway',
                    'source':'simulation','poll_interval_seconds':0.2,'timeout_seconds':2,'reconnect_delay_seconds':0.2,
                    'machines':[{'machine_id':machine.machine_id,'tags':[
                        {'name':'temperature_actual','node_id':f'ns=2;s={machine.machine_id}.temperature_actual'},
                        {'name':'machine_state','node_id':f'ns=2;s={machine.machine_id}.machine_state'}]}]}
            task=asyncio.create_task(poll_opcua(config,store))
            for _ in range(30):
                if store.count(): break
                await asyncio.sleep(0.1)
            assert store.count()>0
            row=store.pending()[0][1]
            assert row['source']=='simulation' and row['quality']=='GOOD'
            assert row['values']['temperature_actual']>0
            assert row.get('gateway_received_at') and row.get('timestamp')
        finally:
            if task:
                task.cancel()
                try: await task
                except asyncio.CancelledError: pass
            store.close(); await sim.stop()
    asyncio.run(scenario())
