# Security and deployment boundaries

**Updated:** 2026-12-05 (UTC). Phase 2.1 security changes are local/tested unless explicitly marked remote below; do not treat this document as production sign-off.

## Implemented in repository

- Supabase access tokens are accepted only with ES256/RS256, trusted JWKS `kid`, issuer, audience, expiry/iat and subject validation. Tenant permissions come from application profiles, active memberships, roles and factory access, not untrusted client claims.
- API list/history/alarm/factory/machine routes use backend tenant/factory scoping. PostgreSQL direct connections do not automatically apply end-user JWT RLS; backend authorization remains required.
- PostgreSQL RLS/grants from Alembic revision `769f6b8ac412` are applied on the verified project. All 29 app tables are RLS-enabled and 12 SELECT policies were verified. A transactional synthetic claim test passed for DB role `authenticated`; real signed JWT/PostgREST tests remain pending.
- Phase 2.1 revision `91485b87d171` strengthens tenant/factory FK consistency; checks for inconsistent rows before constraints and does not delete or repair data. It is forward-only.
- Telemetry receipt hash binds message ID to payload and tenant/factory/gateway identity. Exact duplicates can be acknowledged after persistence; mismatched IDs fail. Legacy unverified receipts are not acknowledged as exact duplicates.
- MQTT ACKs are HMAC signed and bound to topic identity/message receipt; gateway only removes a row already in its durable queue after checking the ACK. Production startup rejects absent broker TLS/auth/allowlist/ACK secret configuration.
- Gateway credentials are hashed in the DB. Do not place server keys, passwords, database URLs, or real tokens in the repo, frontend bundle, or this document.
- No physical PLC write/control endpoint exists. Alarm acknowledgement is an ERP audit record only and never resets machine output/alarm state.

## Remote Supabase settings (observed)

The project ref was verified as `dycumykhciwzplyiqftz` before the Auth configuration change. `disable_signup` is now `true` (invite-only); email is enabled and auto-confirm disabled. TOTP enrollment/verification are available, but that does not establish universal MFA enforcement. The existing site URL is `http://localhost:3000` and redirect allowlist is empty. No production redirect URL was invented. Core/RLS/integrity migrations were applied after exact-ref confirmation; there are no persistent synthetic rows, Auth users, or deployed secrets.

## Required before deployment

1. Immediately before every remote mutation, confirm ref exactly `dycumykhciwzplyiqftz`; never touch another project.
2. Re-read remote schema/history and take/verify a backup/restore point before migrations. Do not run destructive cleanup or unreviewed downgrades.
3. Supply the actual deployed Auth invite callback and add only its exact approved URI to the allowlist. Keep sign-up disabled; test invite/accept end-to-end.
4. Provision a first platform administrator by a reviewed, auditable procedure. Keep the Supabase service-role key server-only.
5. Configure secret-manager-backed `DATABASE_URL`, gateway credentials, MQTT username/password, TLS CA, topic ACL, and per-gateway ACK secrets. Rotate credentials. Never use demo Mosquitto config outside local tests.
6. Test positive and negative tenant RLS cases against live PostgreSQL/PostgREST under real JWT claims, while retaining backend scope enforcement.
7. Confirm AAL2 for privileged actions with verified token claims; distinguish Auth TOTP availability from enforced policy.
8. Keep PLC on an approved segmented network with read-only credentials and site-approved nodes; never expose it to the internet.

## Verification gaps

Live PostgreSQL migrations were applied and a synthetic authenticated-role RLS isolation test passed; this does not establish real signed JWT/PostgREST/API behavior. No real Auth invite/login/JWKS, MQTT broker TLS/ACL/outage E2E, secret rotation, backup restore, load test, Windows run, or real PLC read test has been performed. Local pytest and offline SQL alone are not substitutes for those tests.
