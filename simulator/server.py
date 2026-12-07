"""Deterministic, explicitly simulated three-furnace OPC UA server."""
from __future__ import annotations
import asyncio, os, time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from asyncua import Server, ua

NAMESPACE = "urn:industrial-erp:factory-simulator"

@dataclass
class Furnace:
    machine_id: str
    name: str
    actual: float
    target: float
    state: str = "HEATING"
    burner: bool = True
    alarm: bool = False
    sensor_bad: bool = False
    gas_total: float = 0.0
    energy_total: float = 0.0
    values: dict[str, object] = field(default_factory=dict)
    nodes: dict[str, object] = field(default_factory=dict)

class FactorySimulator:
    def __init__(self, seed: int = 17):
        # Seed is recorded for repeatability; this model intentionally has no random noise.
        self.seed = seed
        self.machines = [Furnace("furnace-melt-01", "Eritme fırını 01", 420.0, 735.0),
                         Furnace("furnace-hold-01", "Bekletme fırını 01", 610.0, 680.0, "HOLDING"),
                         Furnace("furnace-homo-01", "Homojenizasyon fırını 01", 280.0, 540.0)]
        self.server: Server | None = None
        self._last = time.monotonic()

    async def start(self, endpoint: str | None = None) -> None:
        self.server = Server()
        await self.server.init()
        self.server.set_endpoint(endpoint or os.getenv("OPCUA_ENDPOINT", "opc.tcp://0.0.0.0:4840/freeopcua/server/"))
        idx = await self.server.register_namespace(NAMESPACE)
        root = await self.server.nodes.objects.add_object(idx, "IndustrialFactory")
        for machine in self.machines:
            obj = await root.add_object(idx, machine.machine_id)
            specs = {"temperature_actual": (machine.actual, "degC"), "temperature_target": (machine.target, "degC"),
                     "burner_active": (machine.burner, "bool"), "gas_total_nm3": (machine.gas_total, "Nm3"),
                     "energy_total_kwh": (machine.energy_total, "kWh"), "machine_state": (machine.state, "state"),
                     "alarm_active": (machine.alarm, "bool"), "sensor_quality": ("GOOD", "quality")}
            for key, (value, _unit) in specs.items():
                node = await obj.add_variable(ua.NodeId(f"{machine.machine_id}.{key}", idx), key, value)
                machine.nodes[key] = node
        await self.server.start()
        self._last = time.monotonic()

    async def stop(self) -> None:
        if self.server: await self.server.stop()

    async def step(self, dt: float | None = None) -> None:
        now = time.monotonic()
        elapsed = max(0.0, min(dt if dt is not None else now - self._last, 2.0))
        self._last = now
        for m in self.machines:
            if m.state == "FAULT": m.burner = False
            elif m.state == "OFF": m.burner = False
            elif m.state == "COOLING": m.burner = False
            else: m.burner = True
            if m.burner:
                # First-order thermal approach; simulation values are not operating recipes.
                m.actual += max(0.0, m.target - m.actual) * min(1.0, elapsed / 180.0)
                m.energy_total += 18.5 * elapsed / 3600.0
                m.gas_total += 42.6 * elapsed / 3600.0
            else:
                m.actual += (22.0 - m.actual) * min(1.0, elapsed / 2400.0)
            m.values = {"temperature_actual": round(m.actual, 2), "temperature_target": m.target,
                        "burner_active": m.burner, "gas_total_nm3": round(m.gas_total, 4),
                        "energy_total_kwh": round(m.energy_total, 4), "machine_state": m.state,
                        "alarm_active": m.alarm, "sensor_quality": "BAD" if m.sensor_bad else "GOOD"}
            for key, node in m.nodes.items(): await node.write_value(m.values[key])

    def set_scenario(self, machine_id: str, scenario: str, target: float | None = None) -> dict:
        m = next((x for x in self.machines if x.machine_id == machine_id), None)
        if not m: raise KeyError(machine_id)
        if scenario not in {"OFF", "HEATING", "HOLDING", "PRODUCTION", "COOLING", "FAULT", "MAINTENANCE"}:
            raise ValueError("Unsupported simulation scenario")
        m.state = scenario
        if target is not None: m.target = float(target)
        m.alarm = scenario == "FAULT"
        return self.snapshot(m)

    def trigger(self, machine_id: str, event: str, enabled: bool = True) -> dict:
        m = next((x for x in self.machines if x.machine_id == machine_id), None)
        if not m: raise KeyError(machine_id)
        if event == "high_temperature": m.alarm = enabled; m.actual = max(m.actual, m.target + 30) if enabled else m.actual
        elif event == "gas_pressure": m.alarm = enabled
        elif event == "sensor_failure": m.sensor_bad = enabled
        elif event == "motor_fault": m.alarm = enabled
        else: raise ValueError("Unsupported simulation event")
        return self.snapshot(m)

    @staticmethod
    def snapshot(m: Furnace) -> dict:
        return {"machine_id": m.machine_id, "name": m.name, "state": m.state,
                "source": "simulation", "quality": m.values.get("sensor_quality", "GOOD"),
                "values": m.values or {"temperature_actual": round(m.actual, 2), "temperature_target": m.target,
                                        "burner_active": m.burner, "alarm_active": m.alarm}}

    def status(self) -> list[dict]: return [self.snapshot(m) for m in self.machines]

async def serve_forever() -> None:
    sim = FactorySimulator(); await sim.start()
    try:
        while True: await sim.step(); await asyncio.sleep(1)
    finally: await sim.stop()

if __name__ == "__main__": asyncio.run(serve_forever())
