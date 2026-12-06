from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from backend.app.models import Base, Factory, Gateway, Machine, PlcDevice, Tag, TagMapping, Tenant
from backend.scripts.seed_phase22_fixtures import MACHINES_A, MACHINES_B, seed_fixtures


def test_phase22_fixture_seed_is_idempotent_and_simulation_only(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'phase22-fixtures.sqlite3'}")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as db:
            first_counts, config = seed_fixtures(db, "a" * 48)
            db.commit()
            assert first_counts["created"] > 0
            assert config["source"] == "simulation"
            assert config["transport"] == "http"
            assert len(config["machines"]) == len(MACHINES_A) == 3
            assert len(MACHINES_B) == 1
            assert db.scalar(select(Tenant).where(Tenant.id == "phase22-int-tenant-a")).name == "ERP-SON Integration Test A"
            assert db.scalar(select(Factory).where(Factory.id == "phase22-int-factory-a")) is not None
            assert db.scalar(select(Gateway).where(Gateway.id == "phase22-sim-gateway-a")) is not None
            assert db.scalar(select(PlcDevice).where(PlcDevice.id == "phase22-opcua-plc-a")).is_read_only is True
            assert db.scalar(select(Machine).where(Machine.id == "furnace-melt-01")).tenant_id == "phase22-int-tenant-a"
            assert db.scalar(select(Tag).where(Tag.machine_id == "furnace-melt-01")).description.startswith("Synthetic simulator fixture")
            assert db.scalar(select(TagMapping).where(TagMapping.machine_id == "furnace-melt-01")) is not None

            second_counts, second_config = seed_fixtures(db, "a" * 48)
            db.commit()
            assert second_counts["created"] == 0
            assert second_counts["existing"] == first_counts["created"]
            assert second_config == config
            assert db.scalar(select(Tenant).where(Tenant.id == "phase22-int-tenant-a")).name == "ERP-SON Integration Test A"
    finally:
        engine.dispose()
