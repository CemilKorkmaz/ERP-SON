import asyncio, json, socket
from gateway.core import StoreAndForward, poll_opcua
from simulator.server import FactorySimulator

def test_simultaneous_alarms_end_independently_and_keep_legacy_wire_flag():
    from backend.app.main import TelemetryIn, _update_alarm_lifecycle
    from unittest.mock import Mock
    from datetime import datetime, timedelta, timezone
    import uuid

    sim = FactorySimulator()
    mid = sim.machines[0].machine_id
    db, active = Mock(), {}
    started = datetime.now(timezone.utc)
    def apply(values, tick, source="simulation"):
        row = TelemetryIn(schema_version=1, message_id=str(uuid.uuid4()),
            tenant_id="demo-tenant", factory_id="demo-factory", gateway_id="demo-gateway",
            machine_id=mid, timestamp=started+timedelta(seconds=tick), source=source,
            values=values, quality="GOOD")
        _update_alarm_lifecycle(db, row, active)

    for i, event in enumerate(("gas_pressure", "motor_fault", "high_temperature")):
        sim.trigger(mid, event)
        asyncio.run(sim.step(1))
        apply(sim.machines[0].values, i)
    assert {a.title for a in active.values()} == {"Gaz basıncı", "Motor arızası", "Yüksek sıcaklık"}
    assert db.add.call_count == 3
    for i, event in enumerate(("motor_fault", "gas_pressure", "high_temperature")):
        values = sim.trigger(mid, event, False)["values"]
        assert values["alarm_active"] == (i < 2)
        apply(values, i+3)
        assert len(active) == 2-i
    assert all(call.args[0].status == "ended" for call in db.add.call_args_list)
    apply({"alarm_active": True}, 7, "opcua")
    assert next(iter(active.values())).title == "Alarm Active"
    apply({"alarm_active": False}, 8, "opcua")
    assert not active


def test_live_claim_waits_for_poll_completion_but_not_for_stalled_sensor():
    from gateway.core import _coalesce_live_poll
    async def exercise():
        complete = asyncio.Event()
        waiting = asyncio.create_task(_coalesce_live_poll(complete, .2))
        await asyncio.sleep(0)
        assert not waiting.done()
        complete.set()
        await waiting
        complete.clear()
        await asyncio.wait_for(_coalesce_live_poll(complete, .2), timeout=.5)
    asyncio.run(exercise())

def test_simulator_commands_return_current_values_and_recover_from_overheat():
    sim = FactorySimulator()
    mid = sim.machines[0].machine_id
    asyncio.run(sim.step(1))
    hot = sim.trigger(mid, "high_temperature")["values"]
    assert hot["alarm_active"] and not hot["burner_active"]
    assert hot["temperature_actual"] > hot["temperature_target"]
    assert sim.trigger(mid, "sensor_failure")["quality"] == "BAD"
    assert sim.trigger(mid, "sensor_failure", False)["quality"] == "GOOD"
    reset = sim.set_scenario(mid, "HOLDING", 720)["values"]
    assert not reset["alarm_active"] and reset["machine_state"] == "HOLDING"
    assert reset["temperature_target"] == 720
    asyncio.run(sim.step(2))
    cooled = sim.status()[0]["values"]
    assert 720 < cooled["temperature_actual"] < hot["temperature_actual"]
    assert cooled["gas_total_nm3"] == hot["gas_total_nm3"]
    assert not sim.set_scenario(mid, "MAINTENANCE", 900)["values"]["burner_active"]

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
            # Replace only the OPC UA server. The gateway task must recover by itself.
            await sim.stop()
            await asyncio.sleep(0.6)
            sim = FactorySimulator(seed=21)
            sim.set_scenario(machine.machine_id, "FAULT")
            await sim.start(endpoint)
            await sim.step(1)
            for _ in range(60):
                if any(data["values"].get("machine_state") == "FAULT"
                       for _, data in store.pending()):
                    break
                await asyncio.sleep(0.1)
            else:
                raise AssertionError("No telemetry after OPC UA server restart")
        finally:
            if task:
                task.cancel()
                try: await task
                except asyncio.CancelledError: pass
            store.close(); await sim.stop()
    asyncio.run(scenario())
