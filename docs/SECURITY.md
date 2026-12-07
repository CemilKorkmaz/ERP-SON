# Security posture — Phase 2.2 work

- Only Supabase ref `dycumykhciwzplyiqftz` is authorized. It was listed before the Auth URL update. No DB fixture or telemetry mutation was made in this continuation.
- Auth update response set `http://localhost:5173` Site URL and exact allowlist URLs root + `/reset-password`; signup stayed disabled. Readback failed with management API 502; returned optional config fields showed nulls compared with earlier values. Verify Auth settings before relying on them; no speculative restore.
- No `DATABASE_URL`, service-role key, publishable key or MQTT credential was present in execution environment. The cloud preflight refuses missing DSN/TLS CA and superuser API role. Do not store credentials in `.env` tracked by Git, frontend builds, logs or this report.
- Added explicit local-only `.env.cloud.local` flow; frontend gets only public Supabase URL/publishable key; DB and service-role values are passed only to backend/preflight. Fixture DB DSN is separate from API runtime DSN.
- Synthetic Auth users use email-confirmed admin creation only if explicitly configured; no real e-mail delivery. Passwords remain in local environment and are never printed. No user was created in this session.
- The fixture creator has fixed synthetic IDs, exact project guard, explicit write opt-in, matching role, TLS verification and idempotency; no delete/update outside test Gateway token rotation. Not executed against remote DB.
- Cloud Gateway now rejects implicit demo token. Production-style cloud UI does not display local demo machine fallback on empty API response.
- Real JWT/JWKS, AAL2, PostgREST RLS, revocation/WebSocket, DB runtime privileges, MQTT TLS/ACL and outage safety are unverified. Preserve backend tenant enforcement and read-only PLC boundary.
