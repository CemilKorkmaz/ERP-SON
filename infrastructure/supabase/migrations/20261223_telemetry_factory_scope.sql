-- Running upgrade bc419ad67e21 -> ca7d55e136b2

ALTER POLICY telemetry_read_scoped ON public.telemetry
            USING ((tenant_id, factory_id) IN (
                SELECT f.tenant_id, f.id FROM public.factories AS f
                WHERE public.erp_can_access_factory(f.tenant_id, f.id)
            ));

UPDATE alembic_version SET version_num='ca7d55e136b2' WHERE alembic_version.version_num = 'bc419ad67e21';
