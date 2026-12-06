"""Enable row security and restrict Supabase Data API grants.

Revision ID: 769f6b8ac412
Revises: fbaabff3dbfd
Create Date: 2026-12-06
"""
from alembic import op

revision = "769f6b8ac412"
down_revision = "fbaabff3dbfd"
branch_labels = None
depends_on = None

APP_TABLES = (
    "tenants", "profiles", "permissions", "roles", "role_permissions",
    "tenant_memberships", "factories", "factory_access", "production_lines",
    "gateways", "plc_devices", "machines", "tags", "tag_mappings", "telemetry",
    "telemetry_ingestion_receipts", "machine_latest_values", "machine_status_history",
    "alarm_rules", "alarm_events", "alarm_acknowledgements", "production_orders",
    "production_batches", "energy_readings", "maintenance_orders", "maintenance_records",
    "notifications", "audit_logs", "gateway_health",
)

RLS_SQL = r"""
CREATE OR REPLACE FUNCTION public.erp_is_platform_admin()
RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, auth
AS $$
  SELECT EXISTS (
    SELECT 1 FROM public.profiles p
    WHERE p.id = auth.uid()::text AND p.is_active AND p.is_platform_admin
  );
$$;

CREATE OR REPLACE FUNCTION public.erp_has_active_membership(target_tenant text)
RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, auth
AS $$
  SELECT public.erp_is_platform_admin() OR EXISTS (
    SELECT 1 FROM public.tenant_memberships m
    JOIN public.tenants t ON t.id = m.tenant_id
    WHERE m.tenant_id = target_tenant
      AND m.user_id = auth.uid()::text
      AND m.status = 'active'
      AND t.is_active
  );
$$;

CREATE OR REPLACE FUNCTION public.erp_can_access_factory(target_tenant text, target_factory text)
RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, auth
AS $$
  SELECT public.erp_is_platform_admin() OR (
    public.erp_has_active_membership(target_tenant) AND (
      EXISTS (
        SELECT 1 FROM public.tenant_memberships m
        JOIN public.roles r ON r.tenant_id = m.tenant_id AND r.id = m.role_id
        WHERE m.tenant_id = target_tenant
          AND m.user_id = auth.uid()::text
          AND m.status = 'active'
          AND r.code IN ('tenant_admin', 'owner', 'company_admin')
      ) OR EXISTS (
        SELECT 1 FROM public.factory_access fa
        WHERE fa.tenant_id = target_tenant
          AND fa.factory_id = target_factory
          AND fa.user_id = auth.uid()::text
      )
    )
  );
$$;

REVOKE ALL ON FUNCTION public.erp_is_platform_admin() FROM PUBLIC;
REVOKE ALL ON FUNCTION public.erp_has_active_membership(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.erp_can_access_factory(text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.erp_is_platform_admin() TO authenticated;
GRANT EXECUTE ON FUNCTION public.erp_has_active_membership(text) TO authenticated;
GRANT EXECUTE ON FUNCTION public.erp_can_access_factory(text, text) TO authenticated;

ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM PUBLIC, anon, authenticated;
ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON SEQUENCES FROM PUBLIC, anon, authenticated;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, anon, authenticated;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, anon, authenticated;
GRANT USAGE ON SCHEMA public TO anon, authenticated;

GRANT SELECT ON public.profiles, public.tenants, public.tenant_memberships,
  public.factory_access, public.factories, public.production_lines,
  public.machines, public.telemetry, public.machine_latest_values,
  public.alarm_events, public.alarm_acknowledgements, public.notifications
TO authenticated;

CREATE POLICY profiles_read_self_or_platform_admin ON public.profiles
  FOR SELECT TO authenticated
  USING (id = auth.uid()::text OR public.erp_is_platform_admin());
CREATE POLICY tenants_read_member ON public.tenants
  FOR SELECT TO authenticated
  USING (public.erp_has_active_membership(id));
CREATE POLICY memberships_read_self ON public.tenant_memberships
  FOR SELECT TO authenticated
  USING (user_id = auth.uid()::text OR public.erp_is_platform_admin());
CREATE POLICY factory_access_read_self ON public.factory_access
  FOR SELECT TO authenticated
  USING ((user_id = auth.uid()::text AND public.erp_has_active_membership(tenant_id))
         OR public.erp_is_platform_admin());
CREATE POLICY factories_read_scoped ON public.factories
  FOR SELECT TO authenticated
  USING (public.erp_can_access_factory(tenant_id, id));
CREATE POLICY production_lines_read_scoped ON public.production_lines
  FOR SELECT TO authenticated
  USING (public.erp_can_access_factory(tenant_id, factory_id));
CREATE POLICY machines_read_scoped ON public.machines
  FOR SELECT TO authenticated
  USING (public.erp_can_access_factory(tenant_id, factory_id));
CREATE POLICY telemetry_read_scoped ON public.telemetry
  FOR SELECT TO authenticated
  USING (public.erp_can_access_factory(tenant_id, factory_id));
CREATE POLICY machine_latest_values_read_scoped ON public.machine_latest_values
  FOR SELECT TO authenticated
  USING (public.erp_can_access_factory(tenant_id, factory_id));
CREATE POLICY alarm_events_read_scoped ON public.alarm_events
  FOR SELECT TO authenticated
  USING (public.erp_can_access_factory(tenant_id, factory_id));
CREATE POLICY alarm_acknowledgements_read_scoped ON public.alarm_acknowledgements
  FOR SELECT TO authenticated
  USING (EXISTS (
    SELECT 1 FROM public.alarm_events a
    WHERE a.id = alarm_acknowledgements.alarm_event_id
      AND a.tenant_id = alarm_acknowledgements.tenant_id
      AND public.erp_can_access_factory(a.tenant_id, a.factory_id)
  ));
CREATE POLICY notifications_read_self ON public.notifications
  FOR SELECT TO authenticated
  USING (user_id = auth.uid()::text AND public.erp_has_active_membership(tenant_id));
"""


def _execute_sql_script(script: str) -> None:
    """Execute statements separately; psycopg extended protocol rejects multi-command prepare."""
    start = 0
    i = 0
    in_single = False
    in_dollar = False
    while i < len(script):
        if not in_single and script.startswith("$$", i):
            in_dollar = not in_dollar
            i += 2
            continue
        char = script[i]
        if not in_dollar and char == "'":
            if in_single and i + 1 < len(script) and script[i + 1] == "'":
                i += 2
                continue
            in_single = not in_single
        elif char == ";" and not in_single and not in_dollar:
            statement = script[start:i].strip()
            if statement:
                op.execute(statement)
            start = i + 1
        i += 1
    trailing = script[start:].strip()
    if trailing:
        op.execute(trailing)


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    for table in APP_TABLES:
        op.execute(f'ALTER TABLE public."{table}" ENABLE ROW LEVEL SECURITY')
    _execute_sql_script(RLS_SQL)


def downgrade():
    if op.get_bind().dialect.name != "postgresql":
        return
    # Deliberately retain least-privilege grants and RLS during downgrade. Removing
    # security controls is unsafe; a reviewed, explicit rollback is required.
    op.execute("DROP POLICY IF EXISTS notifications_read_self ON public.notifications")
    op.execute("DROP POLICY IF EXISTS alarm_acknowledgements_read_scoped ON public.alarm_acknowledgements")
    op.execute("DROP POLICY IF EXISTS alarm_events_read_scoped ON public.alarm_events")
    op.execute("DROP POLICY IF EXISTS machine_latest_values_read_scoped ON public.machine_latest_values")
    op.execute("DROP POLICY IF EXISTS telemetry_read_scoped ON public.telemetry")
    op.execute("DROP POLICY IF EXISTS machines_read_scoped ON public.machines")
    op.execute("DROP POLICY IF EXISTS production_lines_read_scoped ON public.production_lines")
    op.execute("DROP POLICY IF EXISTS factories_read_scoped ON public.factories")
    op.execute("DROP POLICY IF EXISTS factory_access_read_self ON public.factory_access")
    op.execute("DROP POLICY IF EXISTS memberships_read_self ON public.tenant_memberships")
    op.execute("DROP POLICY IF EXISTS tenants_read_member ON public.tenants")
    op.execute("DROP POLICY IF EXISTS profiles_read_self_or_platform_admin ON public.profiles")
    op.execute("DROP FUNCTION IF EXISTS public.erp_can_access_factory(text, text)")
    op.execute("DROP FUNCTION IF EXISTS public.erp_has_active_membership(text)")
    op.execute("DROP FUNCTION IF EXISTS public.erp_is_platform_admin()")
    # RLS stays enabled and privileges stay revoked to avoid opening the API by downgrade.
