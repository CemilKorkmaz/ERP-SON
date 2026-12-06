# ERP-SON capacity and cost — measured baseline and unknowns

**Scope:** Read-only snapshot of the authorized ERP-SON Supabase project `dycumykhciwzplyiqftz`; no paid-plan or capacity change was requested or made.

## Current observed database

Latest connector read-only audit:

| Metric | Observed value | Interpretation |
|---|---:|---|
| PostgreSQL | 17.12 | Remote project metadata/catalog query. |
| Application tables | 29 | Plus `alembic_version`; no tenant or telemetry fixtures persisted. |
| Estimated application rows | 0 | `pg_stat_user_tables.n_live_tup` estimate; observed empty test schema, not a workload benchmark. |
| Total database size | 12,662,451 bytes (~12.1 MiB) | Includes Supabase/system/database overhead; not application-only payload. |
| Sum of app relation total sizes | 884,736 bytes (~0.84 MiB) | Empty table/index allocation, not a representative growth baseline. |
| `telemetry` total relation | 40,960 bytes | Empty table and allocated indexes. |
| `telemetry` indexes | 32,768 bytes | No production records. |
| `telemetry_ingestion_receipts` | 8,192 bytes | Empty. |
| `machine_latest_values` | 16,384 bytes | Empty. |
| Foreign keys / public indexes | 50 / 73 | Catalog counts at observation time. |
| Active DB sessions | 1 | Snapshot at one read-only query; not a peak/concurrent connection measurement. |

## Not measured — do not infer

No ingestion benchmark, average record size under production payload, p50/p95 commit time, history query latency, daily growth, connection peak, retention growth, backup/PITR restore time, or Turkey-to-region latency was measured. With zero telemetry rows, average persisted telemetry bytes/row and daily growth are **N/A**, not zero. Supabase plan quotas/pricing were not retrieved and no unlimited-capacity claims are made.

## Required capacity plan before field deployment

1. Capture a representative synthetic workload in an approved test environment with recorded tag count, sample interval, payload size and number of gateways.
2. Measure commit latency, query latency, active/pooler connections, table/index growth and queue backpressure across a controlled duration.
3. Determine retention, partitioning and aggregate strategy with owner approval; preserve alarms, audit and production events independently from high-rate telemetry rollups.
4. Test backup and restore, and define RPO/RTO before ingesting real factory data.
5. Measure RTT/API latency from actual Turkish factory networks to Tokyo and approved European candidates. Region choice also requires data-residency/legal and migration/cost assessment.
6. Review current Supabase plan quotas/charges in the owner dashboard before scale-up; no upgrade or new paid service is authorized here.

## Cost stance

No cost estimate is supplied because plan, compute, storage growth, egress, backup and hosting usage have not been measured. FastAPI, continuous ingestion worker, MQTT broker, frontend hosting/reverse proxy and secret management need runtime infrastructure separate from the Supabase database/Auth. A Supabase healthy status does not mean those services are deployed or included.
