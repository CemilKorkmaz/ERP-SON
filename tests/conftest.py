import os, sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
sys.path.insert(0,str(ROOT/'backend'))

# Isolate tests from a developer's local industrial_erp.db and one another's runs.
os.environ['APP_ENV']='test'
test_db=Path('/tmp')/f'erp_son_pytest_{os.getpid()}.sqlite3'
test_db.unlink(missing_ok=True)
os.environ['DATABASE_URL']=f'sqlite:///{test_db}'

# Test-only schema setup. Runtime/Compose bootstrap the same schema via Alembic.
from backend.app.database import Base, engine
from backend.app.main import ensure_local_demo_seed
Base.metadata.create_all(engine)
ensure_local_demo_seed()
