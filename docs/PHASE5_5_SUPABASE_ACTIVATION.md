# Phase 5.5 — Isolated customer deployment activation

## Purpose and scope

Activate an already prepared **new** customer Supabase profile in a separate, foreground ERP deployment. The original test project remains protected. This tool does not edit the existing .env files, switch the current deployment, create databases/users, apply migrations, add grants, launch the simulator, or start MQTT. HTTPS gateway ingestion is supported by the existing API; gateway commissioning is a separate step.

## Prerequisites

- Use a trusted dedicated deployment host, the reviewed repository version, Python virtual environment with the backend requirements, and Node.js 22 with npm.
- Use the Phase 5.3 encrypted candidate vault and Phase 5.4 preparation/grants/bootstrap procedures. The selected vault profile contains its candidate URL, publishable key, secret key, dedicated runtime DSN, and CA. Do not export a plaintext configuration. If moving profiles, move only the encrypted vault file under the same profile name; keep the passphrase separate.
- The candidate must be different from the original test project and any active project specified in the parent environment. No admin DSN is required for activation.
- The runtime role must be non-superuser, non-BYPASSRLS, have no privileged memberships/ownership/CREATE privileges and have exactly the expected table/column/sequence ACLs. Connection limit must be finite and leave room for three pool connections, zero overflow, and one reserved connection in addition to observed other sessions. Verify/adjust the role's limit as administrator separately if needed. Budget is a startup observation, not a global lease across hosts.
- Exactly one active platform admin profile with a confirmed matching Auth user and at least one active tenant/factory are required for first activation. Confirm the candidate's Auth/JWKS, production SMTP, MFA and redirect settings before customer acceptance.

## Plan, then run

From repository root in the activated Python virtual environment:

```sh
python -m backend.scripts.supabase_activate factory-a --origin https://erp.customer.example --port 8100
```

Enter the encrypted profile passphrase, then the displayed exact PLAN phrase. The plan runs network read-only preflights, validates the actual restricted role and policy/grants, and checks the first confirmed Auth admin. It does not build or start a service. If any check fails, the report is false and contains a sanitized diagnostic code.

```sh
python -m backend.scripts.supabase_activate factory-a --origin https://erp.customer.example --port 8100 --run
```

Enter the passphrase and the exact ACTIVATE phrase shown. The deployment builds a clean temporary frontend with only candidate public settings (no active .env, server key or database DSN). It checks the final bundle's expected project binding and detects literal server credentials. The backend child receives an explicit isolated production environment, verified TLS runtime DSN, JWKS issuer, backend-only secret key, and candidate invite redirect origin. It repeats preflight before importing the application, checks the actual application engine identity, then serves the compiled frontend and API from a single loopback address. A readiness marker is emitted only after Uvicorn starts its own listener. Interactive API docs are disabled. Existing gateway registration and scope authorization are unchanged.

## HTTPS ingress is required

Configure your production reverse proxy, certificate, DNS and Supabase Auth redirect allowlist independently. Do not expose the loopback port directly. The reverse proxy must preserve the exact public Host and proxy WebSocket upgrades; keep frontend, API, health and WebSocket paths on the same origin. For example, within an already provisioned HTTPS server block for the exact origin:

```nginx
location / {
    proxy_pass http://127.0.0.1:8100;
    proxy_http_version 1.1;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto https;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
}
```

This is an illustrative location block, not a full production proxy or certificate configuration. Check /ready via the public HTTPS hostname, validate login/invitation and WebSocket paths, and separately commission the customer gateway. Use a different port/origin/profile for a separate installation. Do not run multiple instances for the same project without a reviewed connection budget and coordination.

## Operational limits and acceptance

The foreground parent starts and stops only its own child. Ctrl+C stops it. Temporary frontend output and materialized CA are cleaned by their contexts on normal exit; abrupt host/process failure can leave temporary public files. The launcher does not kill another process occupying the port. Secrets are transmitted through the backend child environment and live in process memory; OS account/root isolation is required. Raw child/build logs are suppressed to avoid accidental secret leakage. Persistent unattended service management, a production secret manager, diagnostics, real HTTPS ingress, live Auth/SMTP/MFA acceptance, and actual gateway commissioning are not supplied by this checkpoint.

CI uses synthetic values, tests startup and isolation guards, builds a staged frontend, and verifies restricted runtime access against disposable PostgreSQL. It does not deploy a customer or touch the existing Supabase test account.
