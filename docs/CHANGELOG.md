# Changelog

## Phase 2.2 implementation attempt — 2026-12-05

- Confirmed intended Supabase ref before Auth settings update. Update tool reported local Site URL `http://localhost:5173` and exact root/reset allowlist. Subsequent connector read/list calls returned 502; no post-write readback, Auth user or DB rows.
- Ran read-only cloud preflight; it refused before any network call with `DATABASE_URL is unset`.
- Added read-only SQLAlchemy/TLS/project preflight, explicit/idempotent synthetic fixture seed and synthetic Auth Admin provisioning scripts (not run remotely).
- Added local cloud supervisor and Windows/macOS start/stop wrappers; Cloud API secrets are not forwarded to Vite. Added a manual gated CI preflight workflow.
- Prevented cloud UI from falling back to hardcoded demo machines on empty API results; gated simulator controls. Gateway HTTP mode now fails closed rather than using demo token outside local/demo/test.
- Added local tests for fixture idempotency and cloud guards. No real HTTP cloud, Auth/JWT, MQTT, offline, Windows or PLC test yet.
