# Capacity and cost status — Phase 2.2

No capacity measurements were made in this phase. Database connection was not established by FastAPI; no telemetry rows or load were generated. Previous empty-schema size/count figures are not workload baselines. Daily growth, row size, ingestion time, query latency, peak connections and restore time remain unknown.

Phase 2.2 focuses on a small synthetic HTTP test. After runtime DSN is available, run controlled 100-message validation first, then measure transaction/query timings and DB/index growth. Do not extrapolate industrial rates without configured gateway/tag count and sample intervals. Preserve alarm/audit events when future aggregation/retention policy is designed. No plan upgrade, paid service or region move was requested or made.

## Phase 2.3 capacity measurement status

A batch benchmark utility is now available: `scripts/benchmark_telemetry_batch.py --url <API-base> --jsonl <payload-file> --batch-size 100`; `GATEWAY_TOKEN` is read from the environment. It reports caller-side accepted messages/sec and batch latency percentiles, not PostgreSQL-only timing. It requires valid messages authorized for the target gateway. Use a dedicated controlled dataset and coordinate cleanup/retention policy before writing any real tenant data.

No benchmark was executed against Supabase or a PLC, and no 10-minute test was run. The user's approximate queue net drain of 7.6/min (2356→2305 over 402s) and 46m16s dashboard age are historical user observations, not our measured capacity. Do not project them into production throughput. Locally, full pytest is 35 passed/1 skipped and the frontend builds. No paid service or project/region change was made.

Gateway configuration defaults are 2-second sampling, 100-message batches, concurrency 2 and 8-second HTTP timeout. These are tunable measurement starting points, not a capacity guarantee.
