import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtemp, mkdir, readFile, rm, copyFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const smokeScript = path.join(root, 'scripts/cloud_playwright_smoke.mjs');
const email = 'ci-browser-fixture@example.invalid';
const password = 'fixture-password-not-a-secret';
const secrets = [email, password];

function html(mode) {
  return `<!doctype html><html lang="tr"><body>
    <form id="login">
      <label for="email">E-posta adresi</label><input id="email" type="email" />
      <label for="password">Parola</label><input id="password" type="password" />
      <button type="submit">Giriş yap</button>
    </form><div id="result"></div>
    <script>
      document.querySelector('#login').addEventListener('submit', event => {
        event.preventDefault();
        ${mode === 'success'
          ? "document.querySelector('#result').innerHTML = '<h2>Üretim durumu</h2>';"
          : "document.querySelector('#result').innerHTML = '<div role=\"alert\">Fixture rejected</div>';"}
      });
    </script>
  </body></html>`;
}

const server = createServer((request, response) => {
  const mode = new URL(request.url, 'http://127.0.0.1').searchParams.get('mode');
  response.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
  response.end(html(mode === 'reject' ? 'reject' : 'success'));
});
await new Promise((resolve, reject) => {
  server.once('error', reject);
  server.listen(0, '127.0.0.1', resolve);
});
const address = server.address();
const fixtureUrl = `http://127.0.0.1:${address.port}/`;
const tempDir = await mkdtemp(path.join(os.tmpdir(), 'erp-cloud-playwright-regression-'));

function run(script, reportPath, overrides = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [script], {
      cwd: root,
      env: {
        ...process.env,
        ERPSON_CLOUD_TEST_A_EMAIL: email,
        ERPSON_CLOUD_TEST_A_PASSWORD: password,
        ERPSON_CLOUD_BROWSER_REPORT: reportPath,
        ERPSON_CLOUD_BROWSER_BASE_URL: fixtureUrl,
        ERPSON_CLOUD_BROWSER_TIMEOUT_MS: '2500',
        ...overrides,
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk; });
    child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk; });
    child.once('error', reject);
    child.once('close', code => resolve({ code, stdout, stderr }));
  });
}

try {
  const successPath = path.join(tempDir, 'success-report.json');
  const success = await run(smokeScript, successPath);
  assert.equal(success.code, 0, `Successful fixture run failed (${success.code}).`);
  const successReport = JSON.parse(await readFile(successPath, 'utf8'));
  assert.equal(successReport.browser_started, true);
  assert.equal(successReport.auth_form_rendered, true);
  assert.equal(successReport.login_succeeded, true);
  assert.equal(successReport.dashboard_rendered, true);
  assert.equal(successReport.passed, true);
  assert.equal(successReport.secrets_written, false);

  const failurePath = path.join(tempDir, 'controlled-failure-report.json');
  const failure = await run(smokeScript, failurePath, {
    ERPSON_CLOUD_BROWSER_BASE_URL: `${fixtureUrl}?mode=reject`,
  });
  assert.notEqual(failure.code, 0, 'Controlled login failure must return non-zero.');
  const failureReport = JSON.parse(await readFile(failurePath, 'utf8'));
  assert.equal(failureReport.passed, false);
  assert.equal(failureReport.stage, 'login_result');
  assert.equal(failureReport.error_category, 'login_rejected');
  assert.equal(failureReport.secrets_written, false);
  for (const secret of secrets) {
    assert.equal(JSON.stringify(failureReport).includes(secret), false, 'Report must not contain credentials.');
  }

  // Copying the entrypoint outside the frontend package deliberately makes
  // ESM resolution unable to find Playwright; the script must still report it.
  const isolatedScripts = path.join(tempDir, 'isolated', 'scripts');
  await mkdir(isolatedScripts, { recursive: true });
  const isolatedScript = path.join(isolatedScripts, 'cloud_playwright_smoke.mjs');
  await copyFile(smokeScript, isolatedScript);
  const importFailurePath = path.join(tempDir, 'import-failure-report.json');
  const importFailure = await run(isolatedScript, importFailurePath);
  assert.notEqual(importFailure.code, 0, 'Missing Playwright must return non-zero.');
  const importReport = JSON.parse(await readFile(importFailurePath, 'utf8'));
  assert.equal(importReport.stage, 'dependency_import');
  assert.equal(importReport.error_category, 'playwright_dependency_unavailable');
  assert.equal(importReport.secrets_written, false);
  for (const secret of secrets) {
    assert.equal(JSON.stringify(importReport).includes(secret), false, 'Import failure report must not contain credentials.');
  }

  console.log('Playwright regression passed: import, Chromium launch, local page, success report, controlled failure, and missing-dependency report.');
} finally {
  await new Promise(resolve => server.close(resolve));
  await rm(tempDir, { recursive: true, force: true });
}

await import('./dashboard_live_regression.mjs');
