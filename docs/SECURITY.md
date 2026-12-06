# ERP-SON security posture and boundaries

**Updated:** 2026-12-05 UTC. Not a production security sign-off.

## Implemented / observed

- Backend source validates Supabase asymmetric ES256/RS256 JWT signatures through JWKS, `kid`, issuer, audience, expiration/issued-at and subject; access comes from database-backed profile/membership/role/factory scope. JWKS cache refreshes after 15 minutes and unknown `kid` triggers refresh. Only mock-key unit tests were run; project signing algorithm and real tokens remain unverified.
- Cloud-mode privileged provisioning checks AAL2 in backend. Project TOTP enrollment/verification are enabled, but no real factor challenge or required-MFA policy was demonstrated.
- Signup is disabled on confirmed project `dycumykhciwzplyiqftz`; email is enabled, email auto-confirm off. No user/invite exists. Current Auth URL is localhost:3000 and redirect allowlist empty; code uses local Vite 5173 and `/reset-password` callback. Owner must approve exact callback.
- Remote catalog confirms RLS on all 29 app tables; 12 SELECT policies; 12 authenticated SELECT table grants, 0 anon table grants. A two-tenant transaction tested PostgreSQL role `authenticated` with a simulated subject claim, passed, then rolled back. Not a real signed JWT/PostgREST/Data API session.
- Backend scope checks remain mandatory: direct API PostgreSQL connections do not inherit user JWT RLS automatically.
- MQTT worker/gateway code has identity-bound signed ACK and commits before ACK; tests are unit/mocked. No broker TLS, auth, topic ACL or real ACK E2E.
- PLC interface remains read-only. Alarm acknowledgement is software audit only; no physical reset/control/write endpoint is intended.

## Secret handling and remote scope

Only project ref `dycumykhciwzplyiqftz` is authorized. Reconfirm immediately before every remote mutation. Do not touch other projects, Supabase-managed schemas, create projects, change regions, delete data or make destructive migrations without explicit approval. Keep service role, DB credentials, MQTT/gateway secrets and user tokens out of Git, browser build, logs and this document. Use separate migration owner and restricted runtime database role.

A targeted repository grep found no service-role key, private JWT pattern, AWS key, private-key block or credential-bearing PostgreSQL URL; only tracked environment file was `.env.example`. This is not equivalent to a full secret scanning service.

## Must be validated before deployment

- Real Supabase Auth invite, password, refresh/revoke, TOTP and AAL2 tests with a disposable identity.
- Valid and invalid live project JWT cases; issuer/audience/expiry/signature/key rotation and membership revocation; WebSocket same checks.
- Direct PostgREST `anon`/`authenticated` policy behavior and backend tenant enforcement, including cross-tenant denied writes and gateway machine assignments.
- TLS chain, MQTT user auth, per-gateway ACL, topic denial and broker policy against a real broker.
- Secret provisioning and rotation, audit/log redaction, rate/replay controls, least-privilege DB role, backup/restore and production threat review.
- OPC UA read-only credentials and certificate validation in an approved isolated lab. Never expose PLC to internet or add output writes/resets/safety bypass.
