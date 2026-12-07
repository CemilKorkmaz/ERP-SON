import { chromium } from 'playwright';
import fs from 'node:fs';
import path from 'node:path';
import { performance } from 'node:perf_hooks';

const reportPath = process.env.ERPSON_CLOUD_BROWSER_REPORT || '/tmp/cloud-browser-report.json';
const report = { test: 'playwright_supabase_erp_screen', project_ref: 'dycumykhciwzplyiqftz',
  duration_seconds: 0, browser_started: false, auth_form_rendered: false, login_succeeded: false,
  dashboard_rendered: false, secrets_written: false, passed: false };
const started = performance.now();
let browser;
try {
  const email = process.env.ERPSON_CLOUD_TEST_A_EMAIL || '';
  const password = process.env.ERPSON_CLOUD_TEST_A_PASSWORD || '';
  if (!email || !password) throw new Error('missing browser account config');
  browser = await chromium.launch({ headless: true });
  report.browser_started = true;
  const page = await browser.newPage();
  page.setDefaultTimeout(20000);
  await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
  await page.getByLabel('E-posta adresi').fill(email);
  await page.getByLabel('Parola').fill(password);
  report.auth_form_rendered = true;
  await page.getByRole('button', { name: 'Giriş yap' }).click();
  await page.getByRole('heading', { name: 'Üretim durumu' }).waitFor();
  report.login_succeeded = true;
  report.dashboard_rendered = true;
  report.passed = true;
} catch (error) {
  report.failure = error?.name || 'BrowserSmokeError';
} finally {
  report.duration_seconds = Number(((performance.now() - started) / 1000).toFixed(3));
  if (browser) await browser.close();
  fs.mkdirSync(path.dirname(reportPath), { recursive: true });
  fs.writeFileSync(reportPath, JSON.stringify(report, null, 2), { mode: 0o600 });
  console.log(JSON.stringify(report));
}
if (!report.passed) process.exit(1);
