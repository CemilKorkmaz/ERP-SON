import asyncio
import ctypes
import socket
import struct

import pytest

from gateway.core import StoreAndForward, poll_opcua
from gateway.field_reader import validate


@pytest.mark.parametrize("protocol",["s7","modbus_tcp"])
def test_boundary(protocol):
    cfg=dict(input_protocol=protocol,endpoint="tcp://127.0.0.1:15020",source="simulation",machines=[])
    for kwargs in [dict(source="opcua"),dict(endpoint="tcp://192.0.2.1:15020"),dict(endpoint="tcp://127.0.0.1:102")]:
        with pytest.raises(ValueError):
            validate({**cfg,**kwargs})
    with pytest.raises(ValueError):
        validate(cfg,True)


@pytest.mark.parametrize("protocol",["s7","modbus_tcp"])
def test_gateway_loopback(protocol,tmp_path):
    pytest.importorskip("snap7" if protocol=="s7" else "pymodbus")
    asyncio.run(exercise(protocol,tmp_path))


async def exercise(protocol,tmp_path):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        port=sock.getsockname()[1]
    s7=protocol=="s7"
    machines=[]
    for i in range(3):
        base=i*(8 if s7 else 4)
        machines.append(dict(machine_id=f"oven-{i}",tags=[
            dict(name="temperature_actual",read_only=True,address=base,type="float32",db=1),
            dict(name="burner_active",read_only=True,address=base+(4 if s7 else 2),type="bool",bit=1,db=1)]))
    cfg=dict(endpoint=f"tcp://127.0.0.1:{port}",source="simulation",input_protocol=protocol,
             tenant_id="demo",factory_id="test",gateway_id="virtual",machines=machines,
             poll_interval_seconds=.1,reconnect_delay_seconds=.15)
    store=StoreAndForward(str(tmp_path/"queue.sqlite"))
    stop=asyncio.Event()
    async def start(v):
        raw=b"".join(struct.pack(">fBBBB",v+i,2,2,0,0) for i in range(3))
        if s7:
            import snap7.server
            server=snap7.server.Server()
            server.memory=(ctypes.c_uint8*len(raw)).from_buffer_copy(raw)
            server.register_area(snap7.type.SrvArea.DB,1,server.memory)
            server.start_to("127.0.0.1",tcp_port=port)
        else:
            from pymodbus.datastore import ModbusSequentialDataBlock,ModbusServerContext,ModbusDeviceContext
            from pymodbus.server import ModbusTcpServer
            block=ModbusSequentialDataBlock(1,list(struct.unpack(">12H",raw)))
            ctx=ModbusServerContext(devices=ModbusDeviceContext(hr=block),single=True)
            server=ModbusTcpServer(ctx,address=("127.0.0.1",port))
            await server.serve_forever(background=True)
        return server
    async def close(server):
        if s7:
            await asyncio.to_thread(server.stop)
        else:
            await server.shutdown()
    async def until(v):
        for _ in range(100):
            samples=[x for _,x in store.pending(1000)]
            if {x["values"]["temperature_actual"] for x in samples}>=set(range(v,v+3)):
                assert all(x["quality"]=="GOOD" and x["source"]=="simulation" and x["values"]["burner_active"] for x in samples)
                assert len({x["message_id"] for x in samples})==len(samples)
                return
            await asyncio.sleep(.08)
        if task.done():
            task.result()
        pytest.fail("Missing sample")
    server=await start(650)
    task=asyncio.create_task(poll_opcua(cfg,store,stop_event=stop))
    try:
        await until(650)
        await close(server)
        server=None
        await asyncio.sleep(.4)
        count=store.count()
        await asyncio.sleep(.4)
        assert store.count()==count
        server=await start(710)
        await until(710)
    finally:
        stop.set()
        await asyncio.wait_for(task,6)
        if server:
            await close(server)
