"""Local simulation-only control API and OPC UA endpoint."""
import asyncio, os
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from simulator.server import FactorySimulator

sim = FactorySimulator(seed=int(os.getenv("SIMULATOR_SEED", "17")))

@asynccontextmanager
async def lifespan(_app):
    if os.getenv("SIM_CONTROL_ENABLED", "true").lower() != "true":
        yield; return
    await sim.start()
    async def tick():
        while True: await sim.step(); await asyncio.sleep(1)
    task = asyncio.create_task(tick())
    try: yield
    finally: task.cancel(); await sim.stop()

app = FastAPI(title="Factory Simulator (simulation only)", lifespan=lifespan)

class Scenario(BaseModel):
    scenario: str
    target_temperature: float | None = None

class Event(BaseModel):
    event: str
    enabled: bool = True

@app.get("/health")
def health(): return {"status": "ok", "source": "simulation", "control_enabled": os.getenv("SIM_CONTROL_ENABLED", "true").lower() == "true"}
@app.get("/api/simulator/machines")
def machines(): return sim.status()

def require_simulation_control() -> None:
    if os.getenv("SIM_CONTROL_ENABLED", "true").lower() != "true":
        raise HTTPException(403, "Simulation controls are disabled")

@app.post("/api/simulator/machines/{machine_id}/scenario")
def scenario(machine_id: str, body: Scenario):
    require_simulation_control()
    try: return sim.set_scenario(machine_id, body.scenario, body.target_temperature)
    except KeyError: raise HTTPException(404, "Machine not found")
    except ValueError as e: raise HTTPException(400, str(e))
@app.post("/api/simulator/machines/{machine_id}/events")
def event(machine_id: str, body: Event):
    require_simulation_control()
    try: return sim.trigger(machine_id, body.event, body.enabled)
    except KeyError: raise HTTPException(404, "Machine not found")
    except ValueError as e: raise HTTPException(400, str(e))
