import os, sqlite3, subprocess, sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]

def test_initial_migration_archives_legacy_sqlite_telemetry_without_loss(tmp_path):
    db_path=tmp_path/'legacy.sqlite3'
    raw=sqlite3.connect(db_path)
    raw.execute('''CREATE TABLE telemetry (id INTEGER PRIMARY KEY, message_id VARCHAR(36) NOT NULL UNIQUE,
        tenant_id VARCHAR(100) NOT NULL, factory_id VARCHAR(100) NOT NULL, gateway_id VARCHAR(100) NOT NULL,
        machine_id VARCHAR(100) NOT NULL, timestamp DATETIME NOT NULL, gateway_received_at DATETIME,
        received_at DATETIME NOT NULL, source VARCHAR(24) NOT NULL, quality VARCHAR(24) NOT NULL,
        values_json TEXT NOT NULL)''')
    raw.execute("INSERT INTO telemetry VALUES (1,'legacy-message','demo-tenant','demo-factory','demo-gateway',"
        "'furnace-melt-01','2026-01-01T00:00:00Z',NULL,'2026-01-01T00:00:01Z','simulation','GOOD',"
        "'{\"temperature_actual\":1}')")
    raw.execute('CREATE INDEX ix_telemetry_tenant_id ON telemetry(tenant_id)')
    raw.commit(); raw.close()
    env={**os.environ,'DATABASE_URL':f'sqlite:///{db_path}'}
    result=subprocess.run([sys.executable,'-m','alembic','upgrade','head'],cwd=ROOT,env=env,
        capture_output=True,text=True,check=False)
    assert result.returncode==0, result.stderr
    migrated=sqlite3.connect(db_path)
    try:
        assert migrated.execute('SELECT message_id FROM legacy_telemetry_archive').fetchone()==('legacy-message',)
        assert migrated.execute('SELECT count(*) FROM telemetry').fetchone()==(0,)
        assert migrated.execute("SELECT count(*) FROM alembic_version").fetchone()==(1,)
    finally: migrated.close()
