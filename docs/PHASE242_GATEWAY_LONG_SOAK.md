# Phase 2.4.2 — Gateway long-soak reliability and resource stability

**Implementation/report status:** the authorized one-hour run on main commit `37d1686` completed generation and reconciliation but failed acceptance solely because zero post-drain growth was treated as falsey/unavailable. It is not accepted. The correction in this PR has not been dispatched to the protected cloud workflow. The mandatory short disposable-PostgreSQL 17 regression must pass on this PR's exact final SHA.

## Purpose and boundaries

This phase reuses the reviewed Phase 2.4.1 production-path harness and runs `gateway/core.py` as a real subprocess. Data travels from the three-machine OPC UA simulator, through the production Gateway and its WAL/FULL-synchronous SQLite store-and-forward queue, over HTTP, through the existing FastAPI ingest endpoint, and into a disposable PostgreSQL 17 fixture in CI or the existing dedicated synthetic cloud fixture after approval. A loopback-only fault proxy returns deterministic HTTP 503 responses during planned transport interruptions and forwards healthy requests to the real API. The Gateway itself is never killed or restarted by the soak.

The Gateway continues OPC UA polling independently from its HTTP lane senders. The report separately reconciles the independent source-read manifest and SQLite source-read/generated/claimed/ACK audits against persisted telemetry and ingestion receipts. It reports strict ending counts for outbound pending, history/live pending, in-flight, blocked and error-queue rows; unavailable counters remain null and fail acceptance.

No production Gateway code, scheduler, lease, SQLite, retry, or PostgreSQL connection-management behavior was changed. Existing retry backoff remains capped and durable, and same-ID retries remain intact. Existing Phase 2.4.1 retry populations are not interchangeable: blocked HTTP requests, per-message retry audit rows, HTTP 503s, and committed-but-unacknowledged requests have different denominators. No reproducible harmful busy-loop or resource defect was established in this phase, so no production correction was justified.

## Separate profiles (shared harness and acceptance)

| Profile | Where it runs | Generation | Faults | Meaning |
|---|---|---:|---|---|
| `short` | Mandatory local regression on disposable PostgreSQL 17 | 180 seconds | One deterministic 30-second outage, followed by a measured healthy recovery window | Short regression only; **not** a one-hour soak |
| `long` | Protected manual cloud workflow only | 3,600 seconds | Three non-overlapping 30/120/300-second planned outages, with at least 30 seconds of verified healthy recovery before another fault | Owner-authorized one-hour generation soak |

Both use three simulator machines and a configured two-second polling interval. The runner measures fault start/end and reports requested schedule separately from actual block duration and first observed blocked request. A successful live source read followed by its durable ACK is the recovery witness; offline-origin and healthy-origin latency samples are reported as disjoint populations.

Generation ends before graceful shutdown. The production sender gets a 45-second bounded drain period; the report also observes SQLite queue depth immediately after shutdown and again five seconds later. This makes generation backlog change, drain change, and post-drain queue change separate fields. A graceful stop is expected; a forced termination, unmeasured strict queue category, or unsettled server request fails closed.

## Bounded metrics and evidence

- **Gateway and API process resources are separate:** Linux `/proc` RSS, virtual size, cumulative CPU time (converted to interval CPU utilization), thread count and file descriptors; baseline, warm-up, p50, p95, max, end and per-hour trend where meaningful. Missing process observations produce null values and an explicit availability flag.
- **Queue/SQLite:** periodic queue-depth sampling; final exact queue categories; SQLite integrity, database/WAL byte counts, generation backlog growth, drain growth, and a separately sampled post-drain growth value.
- **Polling/scheduling/OPC UA:** source reads continue during every outage; per-machine source timestamps produce actual sampling-interval and sampling-delay p50/p95/max, while OPC UA machine-read latency, poll-start drift and poll-elapsed-to-sample timing use bounded aggregates and retain availability indicators. The existing 250 ms sampling-delay reference is reported as a reference, not reinterpreted as a newly approved gate.
- **HTTP and retry populations:** HTTP response latency/status, batch request counts, heartbeat requests, fault responses, faulted batch/message attempts, unique retried messages and per-message retry events are kept distinct. Generation resource sampling uses a five-second interval (about 721 samples over one hour); during the bounded graceful-drain phase, process/queue observations are sampled every 0.5 seconds, with a hard 55-second observation loop. Raw audit IDs remain temporary and are not put in reports.
- **ID reconciliation:** source manifest ↔ source-read audit ↔ durable generated IDs ↔ attempted IDs ↔ ACKed IDs ↔ telemetry IDs ↔ receipt IDs; missing/unknown IDs, duplicate telemetry rows, unresolved queue IDs and every strict final queue category are separately checked. Server settlement precedes independent DB reads and scoped cleanup.
- **Freshness:** machine latest-snapshot ordering is checked against the newest persisted telemetry. The workflow does not claim browser-render freshness; browser p50/p95 remains unmeasured here.

A single RSS increase is not called a leak. The report shows baselines, warm-up, percentiles and end/trend, and distinguishes normal backlog-period movement from drain and post-drain measurements. Proposed owner-review resource targets are a post-drain RSS growth ceiling of 32 MiB over baseline, Gateway thread ceiling 32, file-descriptor ceiling 128, and zero post-drain queue growth. These are proposals only and do **not** gate this profile; the existing approved correctness and safety thresholds remain unchanged.

## Protected workflow and connection budget

`.github/workflows/cloud-integration.yml` adds `run_gateway_cloud_soak_e2e`, default `false`. The soak requires manual dispatch on `main`, the existing `supabase-integration-test` protected Environment approval, existing cloud and OPC UA authorization gates, and a successful mandatory PostgreSQL 17 local-regression job. The repository-wide fixture concurrency lock and `cancel-in-progress: false` remain. The workflow rejects selecting the soak together with any other fixture-writing profile, including HTTP, OPC UA, backlog or offline-recovery writers. The cloud run uses the existing dedicated synthetic fixture and restricted cleanup role; no new secret, Supabase setting or owner installation is introduced.

Only the selected one-hour profile gets the cloud-job timeout extension: 90 minutes instead of the existing 45-minute budget. The 3,600-second generation window already includes all 450 seconds of planned outage time and the verified healthy windows. The remaining 30 minutes provide setup/protected-preflight headroom plus graceful bounded drain, server settlement, reconciliation and cleanup. It does not change the 45-minute budget for other cloud profiles or the 45-minute mandatory local-regression budget.

The runtime connection budget is unchanged: role limit 4; FastAPI pool 3; overflow 0; one slot reserved; zero extra runtime clients; no Gateway PostgreSQL client. The Gateway talks only to HTTP and uses SQLite.

Blocked/failed runs produce sanitized JSON/Markdown reports both when the protected job starts and when the cloud job is skipped, cancelled, or fails before its soak runner starts. The general Supabase integration report includes selected soak status and bounded resource summaries, and fails closed when required evidence is missing. Detailed local CI test timing is enabled with `pytest -q --tb=short --durations=30`; mandatory full test coverage and PostgreSQL regressions are retained.

## Required-resource validation correction

The earlier protected cloud run on `37d1686` measured the queue growth fields as `6.0`, `-3.0`, and `0.0`, but failed because its caller placed these raw numbers in a truthiness list. In Python, the valid zero measurement is falsey. The short PostgreSQL regression did not expose this: it separately computed resource availability using explicit `is not None` checks, then passed only a boolean into the shared ID/recovery acceptance function. The two callers therefore did not share complete resource validation.

The short PostgreSQL regression and cloud runner now both call `validate_required_resource_measurements`. It reports per-field availability/type/finiteness failures; signed finite integer/float queue growth values (including `0` and negative values) are valid measurements, while missing/null/boolean/malformed/non-finite values fail closed. The post-drain queue-zero rule is a separate performance criterion: positive growth remains a valid observation but fails that criterion. No missing value is substituted with zero.

The runner writes sanitized JSON and Markdown detail for ID reconciliation, resource validation reasons, process/queue metrics, retries, interruption/recovery, latency populations, sampling and connection budget. Resource trends use actual elapsed timestamps. During graceful Gateway shutdown it samples resources while the final queue is empty and the process is still alive where timing permits; if this observation cannot be captured it remains explicitly unavailable, not inferred from the generation/drain-boundary sample. Per-fault offline-origin backlog completion is distinct from first fresh live ACK recovery. The legacy non-fault healthy latency population is retained, with additional recovery-period and steady-healthy summaries.

The prior one-hour cloud result remains a failed acceptance run due to the measurement-validity predicate despite successful reconciliation and recovery. This correction has not yet been run against the real cloud fixture; no corrected one-hour acceptance is claimed. The 180-second disposable PostgreSQL test exercises the exact same resource validator as the cloud runner.

## CI duration evidence and efficiency recommendations

Historical PostgreSQL-enabled Actions evidence (not measurements of the new exact-final-SHA revision): the full pytest step took 16:11 on the PR17 push run and 16:10 on the PR run. One preceding CI suite took 15:41, with a separate slow-success backlog regression of 5:49. A historical Actions workflow dispatch was cancelled at its 15-minute job maximum while its pytest step ran for 10:13:47–10:28:36 UTC. These observations motivated retaining a 45-minute local-regression allowance and adding the top-30 per-test duration output. The latest non-PostgreSQL local run took 16.42 seconds (156 passed, 30 skipped); the new short regression itself has not run locally because PostgreSQL was unavailable. CI must verify its exact-final-SHA execution.

Future CI efficiency choices are recommendations only: use the new per-test timing output to identify expensive cases; cache dependencies; consider grouping test jobs only if PostgreSQL fixtures and isolation remain equivalent; evaluate parallelism only after connection-budget and shared-fixture review. Do not remove, weaken, or sample mandatory tests without owner review.

## Exact owner action for a future cloud acceptance run

After the PR is reviewed and merged, dispatch **Authorized Supabase integration tests** from `main` and set exactly:

```text
run_gateway_cloud_soak_e2e = true
```

Leave every other fixture-writing input (`run_600s_http_benchmark`, `run_http_burst_diagnostic`, `run_opcua_gateway_supabase_e2e`, `run_gateway_cloud_backlog_e2e`, and `run_gateway_cloud_offline_recovery_e2e`) `false`. The existing protected Environment approval and existing `ERPSON_CLOUD_OPCUA_E2E_ENABLED=true` authorization must still pass. This PR does not dispatch another cloud run. The earlier run on `37d1686` is a failed acceptance result; the owner must authorize a new run of the corrected workflow and satisfy every gate before one-hour cloud acceptance can be claimed.
