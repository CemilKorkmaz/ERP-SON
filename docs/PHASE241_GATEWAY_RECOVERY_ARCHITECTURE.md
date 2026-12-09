# Phase 2.4.1 — Gateway recovery architecture and baseline gaps

**Status:** architecture/baseline review and opt-in recovery harness are implemented. Local characterization and regression suites pass; the cloud PostgreSQL recovery scenarios have not been run, so recovery is not yet proven.

## Existing production path

1. `gateway/core.py::poll_opcua` connects to the configured OPC UA endpoint, reads every configured machine/tag, and creates a new telemetry message ID for each successful machine sample.
2. In E2E audit mode only, `StoreAndForward.source_read` records the source-read witness (and optionally appends/fsyncs a JSONL manifest record) before `enqueue` inserts the message. That ordering intentionally leaves a read-to-enqueue crash window: a source witness is not evidence that SQLite committed the sample.
3. `StoreAndForward` stores outbound payloads in the configured SQLite file, uses WAL, `synchronous=FULL`, and a 30-second busy timeout. Queue insertion, retry/lease state, and deletion after a valid ACK are committed locally. The queue has separate live/history lanes, lease ownership/expiry, retry-after, and blocked-error state. The exact database path and gateway configuration must be reused on restart; initializing a fresh file is not recovery.
4. `HttpDelivery` sends through the production HTTP client to the configured FastAPI ingestion URL. It does not connect directly to PostgreSQL. ACK handling removes only the IDs accepted by the response; transport/response failures retain messages for retry. Retry delay is capped at 300 seconds. A lease is at least 45 seconds and is extended to cover configured client timeouts. After an abrupt process death, a committed in-flight row is not claimable by a replacement worker until its lease expires; graceful shutdown is not equivalent evidence.
5. The FastAPI ingestion transaction persists telemetry and an idempotency receipt keyed by source message ID. The commit/lost-ACK case must show that the server commit survives while the sender still holds the queue row, and that retrying the same ID produces one telemetry row and one receipt before the sender deletes its row.
6. OPC UA reconnect/backoff is independent of cloud HTTP delivery. An offline-cloud test must therefore break only the Gateway's outbound HTTP route using a runner-local fault point while leaving simulator-to-Gateway OPC UA traffic live.

## Known proof gaps before this phase

- Existing Phase 2.3.2 cloud backlog E2E seeds historical rows directly into SQLite; it demonstrates real HTTP backlog drain plus concurrent OPC UA samples, but not a genuine 120-second transport interruption.
- Existing shutdown E2E exercises graceful shutdown and bounded drain; it does not prove `SIGKILL`/abrupt termination recovery.
- Existing audit source-read manifest is written before SQLite enqueue. Manifest count can therefore exceed committed queue IDs at a crash boundary. Reconciliation must report this population separately and only promise retention for committed SQLite IDs.
- Existing tests cover HTTP error retention and partial ACK behavior, but a deterministic committed-response/lost-ACK integration case must specifically suppress the response after FastAPI commits.
- The `poll_opcua` loop sleeps a full configured interval after completing a poll. Thus observed source-sample intervals include OPC UA read duration, work between polls, and event-loop/OS scheduling delay. The 2-second target is retained; a 250 ms delay threshold must not be changed based on assumption. Phase 2.4.1 will collect separately labeled read-duration and scheduler-drift evidence to explain the observed 264.719 ms P95 without turning this phase into a polling optimization project.
- The 510 `gateway_source_read_to_ack_ms` observations versus 255 live source IDs were caused by `timing_aggregates` appending the same per-message source-read-to-ACK duration once in the generic stage loop and a second time in its ACK coverage pass. The generic-loop duplicate is removed; the reporting regression test now requires exactly one observation per source. Batch-level API stages remain explicitly labeled as batch-level.
- The Gateway polling loop sleeps a full configured interval after each poll. Test-only SQLite audit measurements now capture per-machine OPC UA read duration, elapsed poll work at each sample, and start-to-start drift beyond the configured interval. Poll-start drift and poll-elapsed values are attached to each machine sample in that cycle, so their observation count is a machine-sample population rather than a unique-poll population. The audit writes are enabled only by the existing explicit E2E audit flag, are committed with the queue enqueue transaction, and do not change the scheduler cadence. Sampling delay is also calculated independently from source timestamps with the 2-second target and 250 ms reference retained.

## Baseline reproductions completed before recovery changes

- `test_source_read_witness_is_not_a_committed_queue_message` reproduces the source-witness-before-enqueue crash boundary on a fresh temporary SQLite file: the fsynced source manifest/audit contains the ID, while the reopened database is integral and has zero outbound/generated IDs. This is a population mismatch, not a guarantee that an uncommitted PLC read can be recovered.
- `test_abrupt_restart_waits_for_unexpired_committed_lease` reproduces that a committed in-flight ID survives process close/reopen but cannot be claimed until its persisted lease expires; after explicit expiry the same ID is claimable.
- The runner-local fault proxy has a transport smoke test proving it returns a genuine non-success response while blocked and withholds the response only after an upstream request succeeds. No real cloud workflow was dispatched.

## Recovery bounds to validate

- **Offline delivery:** one retry delay may reach the current 300-second cap. A test-specific 120-second outage should retain the queue and resume after restoration, with bounded worker/connection use; it cannot assert eventual delivery inside the outage itself.
- **Abrupt restart:** a committed in-flight row can wait up to its remaining lease (minimum 45 seconds; potentially longer under configured timeouts) before reclaim. The test will report restart-to-first-claim and restart-to-first-ACK separately and derive its deadline from the actual configured lease and retry state.
- **Read/enqueue crash boundary:** no durability claim is made for OPC UA reads that were not successfully committed to SQLite. The independent source-read manifest exposes, but does not erase, that boundary.

## Reproducible coverage now present

- Local baseline tests use fresh temporary SQLite files to reproduce (a) a source-read witness with no committed outbound row when termination occurs between `source_read` and `enqueue`, and (b) an unexpired in-flight lease that is unavailable to a restarted worker until expiry. They also smoke-test the runner-local proxy's genuine transport failure and post-upstream-success lost-response behavior.
- The gated PostgreSQL/FastAPI integration suite now includes a committed-but-lost-HTTP-ACK test. It verifies one telemetry row and one ingestion receipt after the real API commit, retains the same durable Gateway ID through the lost response, retries that exact ID, and only then deletes the local queue row.
- A second gated integration scenario exercises a 120-second outbound interruption while the local OPC UA simulator stays available, then a `SIGKILL`/same-file-and-config Gateway restart with an actually committed in-flight lease. A standalone opt-in cloud runner additionally reports three scenarios: offline drain/fairness, abrupt restart/lease recovery, and committed-but-lost ACK/idempotency.
- Cloud execution is intentionally not dispatched in this implementation turn. Local unit/regression tests and workflow/preflight/report validation do not establish PostgreSQL/cloud recovery behavior. No production queue or polling scheduler behavior was changed; the polling additions are opt-in audit measurements only.

## Scope / safety

Cloud execution remains opt-in and is not dispatched during implementation. Any cloud workflow must be reviewed-main-only, use existing protected integration Environment/manual approval, existing runtime/cleanup scopes, fixed synthetic machines, shared preflight/API engine and current pool budget (role limit 4; API pool 3; overflow 0; one reserved), serialize fixture use, reject overlap, and use fresh runner-temp SQLite files. No direct Gateway PostgreSQL connection, production setting/secret/role/RLS change, runner-wide network disruption, real firewall change, PLC buffering claim, or production deployment is in scope.
