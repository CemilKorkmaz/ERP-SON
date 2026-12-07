import fs from 'node:fs';
import path from 'node:path';
import { performance } from 'node:perf_hooks';

const reportPath = process.env.ERPSON_CLOUD_BROWSER_REPORT || '/tmp/cloud-browser-report.json';
const report = {
  test: 'playwright_supabase_erp_screen',
  project_ref: 'dycumykhciwzplyiqftz',
  duration_seconds: 0,
  stage: 'dependency_import',
  error_category: null,
  browser_started: false,
  auth_form_rendered: false,
  login_succeeded: false,
  dashboard_rendered: false,
  secrets_written: false,
  passed: false,
};
const started = performance.now();
let browser;
let exitCode = 1;

try {
  // Resolve Playwright relative to this frontend package. Keep the import inside
  // the guarded path so missing npm/browser dependencies still produce a report.
  const { chromium } = await import('playwright');
  report.stage = 'configuration';
  const email = process.env.ERPSON_CLOUD_TEST_A_EMAIL || '';
  const password = process.env.ERPSON_CLOUD_TEST_A_PASSWORD || '';
  if (!email || !password) {
    report.error_category = 'browser_credentials_missing';
    throw new Error('safe failure');
  }

  const baseUrl = process.env.ERPSON_CLOUD_BROWSER_BASE_URL || 'http://127.0.0.1:5173/';
  const timeoutMs = Number(process.env.ERPSON_CLOUD_BROWSER_TIMEOUT_MS || 20000);
  if (!Number.isInteger(timeoutMs) || timeoutMs < 500 || timeoutMs > 60000) {
    report.error_category = 'browser_timeout_configuration_invalid';
    throw new Error('safe failure');
  }

  report.stage = 'browser_launch';
  browser = await chromium.launch({ headless: true });
  report.browser_started = true;
  const page = await browser.newPage();
  page.setDefaultTimeout(timeoutMs);

  report.stage = 'navigation';
  await page.goto(baseUrl, { waitUntil: 'domcontentloaded' });

  report.stage = 'login_form';
  await page.getByLabel('E-posta adresi').fill(email);
  await page.getByLabel('Parola').fill(password);
  report.auth_form_rendered = true;

  report.stage = 'login_submission';
  await page.getByRole('button', { name: 'Giriş yap' }).click();

  report.stage = 'login_result';
  const outcome = await Promise.race([
    page.getByRole('heading', { name: 'Üretim durumu' }).waitFor({ state: 'visible' }).then(() => 'dashboard'),
    page.getByRole('alert').waitFor({ state: 'visible' }).then(() => 'login_error'),
  ]);
  if (outcome === 'login_error') {
    report.error_category = 'login_rejected';
    throw new Error('safe failure');
  }
  report.login_succeeded = true;

  report.stage = 'dashboard';
  await page.getByRole('heading', { name: 'Üretim durumu' }).waitFor({ state: 'visible' });
  report.dashboard_rendered = true;
  report.passed = true;
  exitCode = 0;
} catch {
  // Do not persist exception text: browser errors can contain URLs, query data,
  // response details, or application messages. Stage + fixed category suffice.
  if (!report.error_category) {
    const categories = {
      dependency_import: 'playwright_dependency_unavailable',
      configuration: 'browser_configuration_invalid',
      browser_launch: 'chromium_launch_failed',
      navigation: 'page_navigation_failed',
      login_form: 'login_form_not_rendered',
      login_submission: 'login_submission_failed',
      login_result: 'login_or_dashboard_timeout',
      dashboard: 'dashboard_not_rendered',
    };
    report.error_category = categories[report.stage] || 'browser_smoke_failed';
  }
} finally {
  if (browser) {
    try {
      await browser.close();
    } catch {
      report.passed = false;
      exitCode = 1;
      report.stage = 'browser_close';
      report.error_category = 'browser_close_failed';
    }
  }
  report.duration_seconds = Number(((performance.now() - started) / 1000).toFixed(3));
  try {
    fs.mkdirSync(path.dirname(reportPath), { recursive: true });
    fs.writeFileSync(reportPath, JSON.stringify(report, null, 2), { mode: 0o600 });
    console.log(JSON.stringify(report));
  } catch {
    // Last-resort diagnostic contains only fixed strings; never print the path.
    console.error(JSON.stringify({
      test: report.test,
      stage: 'report_write',
      error_category: 'sanitized_report_write_failed',
      passed: false,
      secrets_written: false,
    }));
    exitCode = 1;
  }
}

process.exitCode = exitCode;
