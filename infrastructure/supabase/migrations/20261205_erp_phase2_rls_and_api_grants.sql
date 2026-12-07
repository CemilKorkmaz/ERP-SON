-- Running upgrade fbaabff3dbfd -> 769f6b8ac412

ALTER TABLE public."tenants" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."profiles" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."permissions" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."roles" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."role_permissions" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."tenant_memberships" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."factories" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."factory_access" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."production_lines" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."gateways" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."plc_devices" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."machines" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."tags" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."tag_mappings" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."telemetry" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."telemetry_ingestion_receipts" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."machine_latest_values" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."machine_status_history" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."alarm_rules" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."alarm_events" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."alarm_acknowledgements" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."production_orders" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."production_batches" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."energy_readings" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."maintenance_orders" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."maintenance_records" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."notifications" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."audit_logs" ENABLE ROW LEVEL SECURITY;

ALTER TABLE public."gateway_health" ENABLE ROW LEVEL SECURITY;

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

UPDATE alembic_version SET version_num='769f6b8ac412' WHERE alembic_version.version_num = 'fbaabff3dbfd';

COMMIT;
