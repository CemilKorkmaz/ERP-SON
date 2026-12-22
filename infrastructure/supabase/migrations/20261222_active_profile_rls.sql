-- Running upgrade 91485b87d171 -> bc419ad67e21

CREATE OR REPLACE FUNCTION public.erp_has_active_membership(target_tenant text)
        RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER
        SET search_path = pg_catalog, public, auth
        AS $$
          SELECT public.erp_is_platform_admin() OR EXISTS (
            SELECT 1 FROM public.tenant_memberships m
            JOIN public.tenants t ON t.id = m.tenant_id
            JOIN public.profiles p ON p.id = m.user_id
            WHERE m.tenant_id = target_tenant AND m.user_id = auth.uid()::text
              AND m.status = 'active' AND t.is_active AND p.is_active
          );
        $$;

ALTER POLICY profiles_read_self_or_platform_admin ON public.profiles
        USING ((id = auth.uid()::text AND is_active) OR public.erp_is_platform_admin());

ALTER POLICY memberships_read_self ON public.tenant_memberships
        USING (public.erp_is_platform_admin() OR (
            user_id = auth.uid()::text AND EXISTS (
                SELECT 1 FROM public.profiles p WHERE p.id = auth.uid()::text AND p.is_active
            )
        ));

UPDATE alembic_version SET version_num='bc419ad67e21' WHERE alembic_version.version_num = '91485b87d171';
