from logging.config import fileConfig
import os
from alembic import context
from sqlalchemy import engine_from_config, pool

config = context.config
# An explicitly supplied, already-open transaction must never fall back to
# DATABASE_URL, engine construction, or the active application's global engine.
external = config.attributes.get("connection")
if external is None:
    from app.database import Base
    from app import models  # noqa: F401
    if config.config_file_name is not None: fileConfig(config.config_file_name)
    database_url = os.getenv("DATABASE_URL")
    if database_url: config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    target_metadata = Base.metadata
else:
    target_metadata = None

def run_migrations_offline():
    url = config.get_main_option("sqlalchemy.url")
    context.configure(url=url, target_metadata=target_metadata, literal_binds=True,
                      dialect_opts={"paramstyle": "named"}, compare_type=True,
                      include_schemas=False)
    with context.begin_transaction(): context.run_migrations()

def run_migrations_online():
    if external is not None:
        context.configure(connection=external, target_metadata=None, include_schemas=False)
        with context.begin_transaction(): context.run_migrations()
        return
    connectable = engine_from_config(config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.", poolclass=pool.NullPool, pool_pre_ping=True)
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata,
                          compare_type=True, include_schemas=False)
        with context.begin_transaction(): context.run_migrations()

if context.is_offline_mode():
    if external is not None:
        raise RuntimeError("external_connection_requires_online_migrations")
    run_migrations_offline()
else: run_migrations_online()
