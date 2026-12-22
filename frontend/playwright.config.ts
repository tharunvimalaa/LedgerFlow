import { defineConfig } from '@playwright/test'

// Driven by deploy/test/uitest.py, which starts an isolated, disposable stack and sets these variables.
const baseURL = process.env.LEDGERFLOW_E2E_BASE_URL
if (!baseURL) {
  throw new Error('LEDGERFLOW_E2E_BASE_URL is not set: run the browser tests with `python3 -I deploy/test/uitest.py`.')
}
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(baseURL)) {
  throw new Error(`refusing to run against ${baseURL}: the browser tests only target a loopback test stack`)
}

export default defineConfig({
  testDir: './e2e',
  // One stack, shared state, tests that start and stop containers: strictly sequential.
  workers: 1,
  fullyParallel: false,
  retries: 0,
  timeout: 90_000,
  expect: { timeout: 15_000 },
  reporter: [['list']],
  outputDir: './test-results',
  use: {
    baseURL,
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    actionTimeout: 10_000,
  },
  projects: [
    {
      name: 'desktop',
      testIgnore: /responsive\.spec\.ts/,
      use: { browserName: 'chromium', viewport: { width: 1440, height: 900 } },
    },
    {
      name: 'mobile',
      testMatch: /(responsive|a11y)\.spec\.ts|shots\.spec\.ts/,
      use: { browserName: 'chromium', viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true, deviceScaleFactor: 2 },
    },
  ],
})
