begin;
create table mes_pilot.stock (
 tenant_id varchar(36) not null, factory_id varchar(36) not null, request_id uuid not null,
 actor varchar(36) not null, recorded_at timestamptz not null default clock_timestamp(),
 body jsonb not null check(jsonb_typeof(body)='object'),
 primary key(tenant_id,factory_id,request_id),
 foreign key(tenant_id,factory_id) references public.factories(tenant_id,id)
);
create index stock_time on mes_pilot.stock(tenant_id,factory_id,recorded_at desc);
alter table mes_pilot.stock enable row level security;
revoke all on mes_pilot.stock from public,anon,authenticated;
grant select,insert on mes_pilot.stock to erp_runtime;
create policy factory_scope on mes_pilot.stock for all to erp_runtime using (tenant_id=current_setting('mes.tenant',true) and factory_id=current_setting('mes.factory',true)) with check (tenant_id=current_setting('mes.tenant',true) and factory_id=current_setting('mes.factory',true));
commit;
