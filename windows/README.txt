ForgeOS Gateway - Phase 4.1.3
Windows x64 simulation-only prototype, not production-ready.
GUI: open UI\ForgeOS-Gateway-UI.exe (keep the complete package intact).
The GUI uses a separate %LOCALAPPDATA%\ForgeOS\demo-ui profile and the same packaged CLI.
Start the local simulator (4840) and local API (8000) separately, then click Baslat.
Ayarlar: edit loopback OPC UA/API ports (1-65535) and polling interval (1-60 seconds).
Machine/tag mappings are displayed read-only in this simulation prototype.
Settings are saved atomically only while the worker is stopped; endpoint changes also require an empty outbound and error queue.
Existing profiles remain compatible. Changing ports does not start a new simulator/API; arrange the local services separately.
CLI equivalent: update-demo --config <existing config> --opcua-port 4840 --api-port 8000 --poll-interval 2
Durdur or window close requests cooperative shutdown. Wait for verification; never delete the queue.
The API indicator measures local API accessibility, not cloud delivery; furnace values are last backend snapshots.
Counters are actual worker session metrics; stale or missing metrics display a dash.
No installer, Windows service, production credentials, real PLC or cloud configuration.

Legacy console commands:
Extract the whole ZIP. Keep ForgeOS-Gateway.exe and _internal together.
Open PowerShell inside the extracted folder:
.\ForgeOS-Gateway.exe self-test
.\ForgeOS-Gateway.exe init-demo --config "$env:LOCALAPPDATA\ForgeOS\demo\config.json"
.\ForgeOS-Gateway.exe check-config --config "$env:LOCALAPPDATA\ForgeOS\demo\config.json"
.\ForgeOS-Gateway.exe run --config "$env:LOCALAPPDATA\ForgeOS\demo\config.json" --stop-file "$env:LOCALAPPDATA\ForgeOS\demo\stop.request"

Run requires a separate local simulator (OPC UA port 4840) and local ForgeOS API (port 8000).
It uses an isolated demo queue and local demo token only. No real PLC or cloud connection.
To request a graceful stop from another terminal, create the stop.request file:
New-Item "$env:LOCALAPPDATA\ForgeOS\demo\stop.request" -ItemType File
Remove only that stop request file after the process has exited, before next run.
Never delete the queue database to recover from a failed connection.
This unsigned developer build is not a Windows service, installer, or production gateway.


Phase 4.2.1 -- read-only commissioning (CLI preview):
.\ForgeOS-Gateway.exe commissioning-preflight --config C:\path\commissioning.json
The profile is separate from the local demo profile. Required JSON keys:
tenant_id, factory_id, gateway_id (non-demo IDs), endpoint (opc.tcp://host:port/path),
backend_url (https://host[:port]), application_uri (client certificate URN),
client_certificate, client_private_key, server_certificate (absolute PEM/DER paths),
https_ca_file (absolute PEM CA bundle path or null for public roots),
poll_interval_seconds (1-60), machines (list of machine_id and tags; each tag has name and node_id).
Example tag name: temperature_actual. Server certificate must be explicitly trusted/pinned;
Basic256Sha256 SignAndEncrypt is mandatory. Obtain the PLC certificate through a trusted
commissioning channel and use a PLC account/session with read-only permissions.
No credentials or private keys should be committed to Git or shared in logs.
The probe reads configured nodes and checks HTTPS /ready only. It never starts ingestion,
writes PLC values, opens the production queue, verifies gateway token authorization,
or claims factory acceptance. Actual production start is intentionally not exposed.
GUI continues to support local simulation only.


Phase 4.2.2 -- gateway authorization (separate read-only CLI check):
.\ForgeOS-Gateway.exe commissioning-auth --config C:\path\commissioning.json
Enter the provisioned gateway token at the hidden console prompt. Do not put the
token in command-line arguments, configuration, shell history or Git.
Noninteractive callers may provide it through a protected stdin pipe.
This uses HTTPS /api/gateway/verify with normal TLS and hostname verification,
no redirects or proxy inheritance. The backend reuses the existing ingestion
principal authorization (tenant/factory/gateway, token hash, active scope and
revocation checks). The endpoint does not record heartbeats or telemetry.
A successful auth check is point-in-time only; it is not provisioning, permanent
authorization, production ingestion, Windows secret storage or real PLC acceptance.
The API must be deployed with the new endpoint before a real commissioning check.


Phase 4.2.3 -- explicit production-profile console runtime (NOT field accepted):
.\ForgeOS-Gateway.exe run-production --config C:\path\commissioning.json --stop-file C:\path\production-data\stop-0123456789abcdef0123456789abcdef.request
Use a new unique 32-hex-character stop filename for each session. Enter the token
at the hidden prompt or supply it via a protected stdin pipe; never store it in JSON.
Startup requires successful online gateway authorization and encrypted PLC tag
preflight. While running, HTTPS outages are buffered durably in production-data.
Authentication failures are retried without acknowledging or discarding records.
The production queue is separate from demo data and bound to the exact identity,
endpoint, mapping and trust files; only polling interval may change in-place.
Certificate renewal or routing changes require an explicit reviewed migration;
never delete the binding marker or database to bypass the safeguard.
To stop, create the selected stop request file from a separate terminal, then wait
for the worker to exit and inspect production-data\shutdown.json.
This command is an opt-in prototype. The GUI remains simulation-only. Persistent
Windows token storage, service operation, offline cold start, disk quota handling,
real PLC commissioning and live cloud acceptance are not implemented/verified here.


Phase 4.2.4 -- production GUI preview:
Open UI\ForgeOS-Gateway-UI.exe, then choose "Uretim modu..." and select a dedicated
production profile directory (create a new directory for a new installation).
The production window edits the commissioning.json profile, certificate paths,
identity, endpoints, interval and machine/tag JSON. Save validates locally and
atomically replaces the profile under the production queue lock. Once the queue
is bound, routing, identity, trust and mappings cannot be changed in-place.
Enter the gateway token, run the connection test, then start. Runtime repeats
the online auth and encrypted source preflight before collecting. The token is
passed through the child stdin pipe and cleared from the form on start; it is
not persisted. Stop requests cooperative shutdown and reports verified closure.
Production indicators come from actual worker metrics; no demo API token or
fabricated temperature snapshots are used in production mode.
The default GUI remains simulation. No Windows service, credential vault,
installer, offline cold start, or physical PLC/cloud acceptance in this phase.


Phase 4.2.5 -- optional Windows DPAPI token storage:
In production GUI, save the profile, enter the provisioned token and choose
"Token'i guvenli sakla". The worker verifies authorization over HTTPS before
replacing any previous encrypted credential. Select the saved-token checkbox,
run the connection test and start. No plaintext credential is saved to JSON.
CLI equivalents:
  ForgeOS-Gateway.exe credential-store --config C:\path\commissioning.json
  ForgeOS-Gateway.exe credential-status --config C:\path\commissioning.json
  ForgeOS-Gateway.exe commissioning-auth --config C:\path\commissioning.json --stored-token
  ForgeOS-Gateway.exe credential-delete --config C:\path\commissioning.json
The run-production command also accepts --stored-token. DPAPI uses current-user
scope, with extra entropy bound to the canonical profile path, identities, routing,
tag mapping and certificate contents. Polling interval changes do not invalidate
the credential. Missing, corrupt, moved or incompatible credentials fail closed.
Deletion removes the local encrypted blob; it does not revoke the server token.
DPAPI protects against offline plaintext exposure, not a malicious process
running as the same Windows user. Protect the profile directory with Windows ACLs.
Do not copy the encrypted credential to another account, machine or installation.
For a future service, provision credentials under that service's own account;
the interactive user's DPAPI credential is not a service-account credential.
No service, auto-start, reboot acceptance or physical PLC/cloud test yet.


Phase 4.3.1 -- native Windows service supervisor (deployment preview):
The Service\ForgeOS-Gateway-Service.exe binary is a native Windows SCM host.
It supervises the existing run-production --stored-token worker, restarts failed
workers with bounded backoff and requests cooperative shutdown on SCM STOP or
SHUTDOWN. A Windows job object contains the launched worker after attachment.
service-status.json is a supervisor state file, not proof of PLC or API health;
SCM RUNNING means the supervisor is running, not that telemetry is being delivered.
The foreground diagnostic mode uses the identical supervisor and account-bound
stored credential, with a fresh host-stop-<32 hex>.request in production-data.
This phase does not supply a production installation command. Use only isolated
test environments until dedicated service-account provisioning and restrictive
ACLs are implemented. Never run the production supervisor as LocalSystem or
from a directory writable by an unprivileged account. The existing interactive
user DPAPI token cannot simply be copied to a service identity.
CI tests the supervisor with the existing synthetic secure OPC UA/HTTPS fixture
and a worker crash with queued measurements, plus actual SCM registration,
automatic-start configuration, failure retry and stop under LocalService with
an intentionally invalid profile. Successful credentialed SCM service operation,
reboot acceptance, installer and physical PLC/cloud tests remain pending.


Phase 4.3.2 -- service identity credential provisioning (pre-installer):
For an already registered, stopped ForgeOS service with a protected binary
directory, protected profile/certificate files, and service-SID-scoped writable
production-data, an elevated administrator may use:
  ForgeOS-Gateway-Service.exe --provision-token --service-name ForgeOSGateway
The SCM launches a one-shot provisioning session, not the collector. Enter the
Gateway token in the hidden console prompt. The token is sent over an exclusive
local named pipe allowing administrators and SYSTEM only; the client verifies the
pipe server PID against SCM. Remote pipe clients are refused. The service child
validates the token via HTTPS and encrypts it with current-user DPAPI under the
actual service account. No token on the command line, environment, or profile.
After provisioning stops, the administrator can start the registered service.
Use a fresh dedicated LocalService installation with its unique service SID
enabled and ACLs granting that SID read/execute on binaries/profile and modify
on production-data; SYSTEM and Administrators retain control. LocalService is
a shared OS account, so DPAPI alone does not isolate it from other LocalService
processes; the service SID ACL is necessary. A privileged administrator remains
trusted. Do not grant general Users access to production-data or private keys.
Do not use the interactive user's profile directory or credential blob as the
service installation. Stop the service before rotating its token; a rejected
token leaves the previous encrypted credential unchanged.
CI tests actual SCM credential provisioning and two start/stop sessions with
disposable encrypted OPC UA and HTTPS API. A production installer that applies
and verifies the ACLs and service registration, physical reboot acceptance,
service monitoring UI, and live factory/cloud tests remain separate work.


Phase 4.4.1 -- machine-wide Turkish Setup.exe preview:
ForgeOS-Gateway-Setup.exe installs the worker, simulation GUI and SCM supervisor
to the fixed 64-bit Program Files\ForgeOS Gateway directory. The protected
profile is separate: ProgramData\ForgeOSGateway\commissioning.json, with queue,
DPAPI credential and service status in production-data. Setup requires elevation,
creates restrictive ACLs and registers the LocalService service with its unique
service SID and restart recovery policy. The uncommissioned service starts on
demand only; Setup never guesses PLC, API or credential settings.
For the current commissioning preview an administrator must create the validated
production profile and copy its certificate/key material into protected paths,
then provision the service token using the installed service EXE:
  "C:\Program Files\ForgeOS Gateway\Service\ForgeOS-Gateway-Service.exe" --provision-token --service-name ForgeOSGateway
After validating the profile and successful credential provisioning, enable
automatic start with sc.exe config ForgeOSGateway start= auto, then start with
sc.exe start ForgeOSGateway. Do not start an uncommissioned service.
The simulation shortcut is intentionally labeled simulation; it is not a
service management console. The interactive production GUI is not the service
account token management UI. Service commissioning wizard/management UI is
remaining work, as is physical reboot acceptance.
An in-place reinstall stops the owned service without force-killing, preserves
the profile, credentials and queue outside Program Files, and resumes a
previously running service. It rejects unexpected service identity, custom
directories, reparse points and unexpected access rules. Uninstall stops and
removes the owned service and installed binaries, retaining all production data
for recovery/reinstallation. It does not revoke a backend token or erase data.
CI tests a real Setup.exe install/reinstall/uninstall with a synthetic secure
PLC/API, including a confirmed offline backlog and exact receipt recovery.
This is a preview: no Authenticode signing, rollback/downgrade acceptance,
physical reboot or real factory acceptance yet. Current cloud credentials are
not modified or embedded into the installer.


Phase 4.4.2 -- installed production service management GUI:
Open "ForgeOS Gateway (Uretim Servisi)" in the Start menu (administrator
elevation required). The simulation shortcut remains separate.
Enter the existing ERP tenant/factory/gateway IDs, secure OPC UA and HTTPS
addresses, application URI, certificate/key files and polling interval. Add
machine IDs and NodeIds in the tag table. Save the profile; selected trust
material is copied by content hash into the protected ProgramData directory.
The existing queue/profile binding still refuses changed routing or trust
material once bound. No queue deletion or migration is offered.
"Baglantiyi test et ve token'i kaydet" performs read-only encrypted OPC UA
and HTTPS readiness, scoped Gateway auth, and actual service-account DPAPI
provisioning. The masked token field is cleared; no Supabase secret is needed.
"Otomatik servisi baslat" enables SCM auto-start, starts the service, and
shows its SCM/worker status; the worker repeats credential and trust checks.
"Servisi durdur" requests cooperative shutdown; auto-start remains configured
for the next boot. Close the UI without stopping the service if desired.
Settings are locked while the service is running. A stored credential file
indicator is not a proof of decryptability or telemetry delivery; verify live
data from the ERP web panel. No certificate rotation or profile migration
with a bound queue is offered; protected unused imported files are retained.
The CI installer test uses the same administration controller with disposable
PLC/API, verifies token rejection and actual service delivery/start/stop,
and launches the installed elevated GUI to verify the saved profile and
mapping table. It is not a complete manual UI usability or reboot test.
Supabase project configuration and physical factory acceptance remain separate.
