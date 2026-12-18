import os, sys
from tempfile import TemporaryDirectory
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
sys.path.insert(0,str(ROOT/'backend'))
sys.path.append(str(ROOT/'scripts'))

# Isolate tests from a developer's local industrial_erp.db and one another's runs.
os.environ['APP_ENV']='test'
_test_dir = TemporaryDirectory(prefix="erp_son_pytest_")
test_db = Path(_test_dir.name) / "test.sqlite3"
os.environ['DATABASE_URL'] = f'sqlite:///{test_db.as_posix()}'

# Test-only schema setup. Runtime/Compose bootstrap the same schema via Alembic.
from backend.app.database import Base, engine
from backend.app.main import ensure_local_demo_seed
Base.metadata.create_all(engine)
ensure_local_demo_seed()

def pytest_sessionfinish(session, exitstatus):
    engine.dispose()
    _test_dir.cleanup()
