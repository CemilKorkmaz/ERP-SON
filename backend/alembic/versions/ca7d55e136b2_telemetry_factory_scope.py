"""Check authenticated telemetry scope per factory instead of per reading."""
from alembic import op

revision = "ca7d55e136b2"
down_revision = "bc419ad67e21"
branch_labels = None
depends_on = None


def upgrade():
    if op.get_bind().dialect.name == "postgresql":
        # Uncorrelated set, evaluated with the caller's factory RLS. Keep the
        # explicit access check even if a future factory policy is broadened.
        op.execute("""
            ALTER POLICY telemetry_read_scoped ON public.telemetry
            USING ((tenant_id, factory_id) IN (
                SELECT f.tenant_id, f.id FROM public.factories AS f
                WHERE public.erp_can_access_factory(f.tenant_id, f.id)
            ))
        """)


def downgrade():
    if op.get_bind().dialect.name == "postgresql":
        op.execute("""
            ALTER POLICY telemetry_read_scoped ON public.telemetry
            USING (public.erp_can_access_factory(tenant_id, factory_id))
        """)
