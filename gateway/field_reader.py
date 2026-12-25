"""Optional read-only Modbus TCP and S7 DB readers for isolated simulations."""
import asyncio
import math
import struct
from urllib.parse import urlsplit


FORMATS = {"float32": "f", "int16": "h", "uint16": "H", "int32": "i", "uint32": "I", "bool": "B"}


def validate(config, secure=False):
    protocol = config["input_protocol"]
    ep = urlsplit(config["endpoint"])
    if (protocol not in ("modbus_tcp","s7") or secure or config.get("source")!="simulation"
            or ep.hostname!="127.0.0.1" or not ep.port or ep.port<1024
            or config["endpoint"]!=f"tcp://127.0.0.1:{ep.port}"):
        raise ValueError("Field pilots require a simulation and an explicit loopback test port")
    for machine in config["machines"]:
        for tag in machine["tags"]:
            if (tag.get("read_only") is not True or tag.get("type") not in FORMATS
                    or type(tag.get("address")) is not int or not 0<=tag["address"]<=65535
                    or not 0<=tag.get("bit",0)<(16 if protocol=="modbus_tcp" else 8)):
                raise ValueError("Invalid read-only field mapping")
            if protocol=="s7" and not 1<=tag.get("db",0)<=65535:
                raise ValueError("Missing S7 DB")
    return ep.port


class Reader:
    def __init__(self,config):
        self.port=validate(config)
        self.config=config
        self.modbus=config["input_protocol"]=="modbus_tcp"
        self.host="127.0.0.1"
        if self.modbus:
            from pymodbus.client import ModbusTcpClient
            self.client=ModbusTcpClient(self.host,port=self.port,timeout=2,retries=0)
        else:
            from snap7.client import Client
            self.client=Client()

    async def connect(self):
        try:
            if self.modbus:
                if not await asyncio.to_thread(self.client.connect):
                    raise ConnectionError("Modbus TCP unavailable")
            else:
                await asyncio.to_thread(self.client.connect,self.host,self.config.get("rack",0),
                                        self.config.get("slot",1),self.port)
        except Exception:
            await self.disconnect()
            raise

    def disconnect_socket(self):
        if self.modbus:
            self.client.close()
        else:
            self.client.disconnect()

    async def disconnect(self):
        await asyncio.to_thread(self.disconnect_socket)

    def read(self,tag):
        fmt=">"+FORMATS[tag["type"]]
        size=struct.calcsize(fmt)
        try:
            if self.modbus:
                count=(size+1)//2
                response=self.client.read_holding_registers(tag["address"],count=count,device_id=tag.get("unit",1))
                if response.isError() or len(response.registers)!=count:
                    raise ConnectionError("Invalid Modbus response")
                raw=b"".join(x.to_bytes(2,"big") for x in response.registers)
            else:
                raw=self.client.db_read(tag["db"],tag["address"],size)
            if tag["type"]=="bool":
                return bool(int.from_bytes(raw,"big") & (1<<tag.get("bit",0)))
            result=struct.unpack(fmt,raw)[0]*tag.get("scale",1)+tag.get("offset",0)
            if not math.isfinite(result):
                raise ValueError("Non-finite reading")
            return result
        except Exception as exc:
            raise ConnectionError("Incomplete field read") from exc
