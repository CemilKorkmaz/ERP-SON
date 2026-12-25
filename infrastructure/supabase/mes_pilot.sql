begin;
create schema mes_pilot;
revoke all on schema mes_pilot from public, anon, authenticated;
create table mes_pilot.orders (
 tenant_id varchar(36) not null, factory_id varchar(36) not null, machine_id varchar(36) not null,
 number varchar(40) not null, revision int not null check (revision>0),
 request_id uuid not null, actor varchar(36) not null, recorded_at timestamptz not null default now(),
 body jsonb not null check (jsonb_typeof(body)='object'),
 primary key (tenant_id,factory_id,number,revision), unique (tenant_id,factory_id,request_id),
 foreign key (tenant_id,factory_id,machine_id) references public.machines(tenant_id,factory_id,id)
);
alter table mes_pilot.orders enable row level security;
revoke all on mes_pilot.orders from public,anon,authenticated;
grant usage on schema mes_pilot to erp_runtime;
grant select,insert on mes_pilot.orders to erp_runtime;
create policy factory_scope on mes_pilot.orders for all to erp_runtime using (tenant_id=current_setting('mes.tenant',true) and factory_id=current_setting('mes.factory',true)) with check (tenant_id=current_setting('mes.tenant',true) and factory_id=current_setting('mes.factory',true));
commit;
