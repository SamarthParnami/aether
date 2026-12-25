import { defineConfig, devices } from '@playwright/test';

// The last one needs no browser at all.
const CHROMIUM_ONLY = ['**/hidden.spec.ts', '**/leak.spec.ts', '**/two-rooms.spec.ts'];

export default defineConfig({
  testDir: 'e2e',
  // Each worker has a server of its own, so a test may kill it.
  workers: process.env.CI ? 2 : 4,
  fullyParallel: true,
  timeout: 90_000,
  expect: { timeout: 15_000 },
  retries: 0, // a test that passes the second time is a finding, not a pass
  forbidOnly: !!process.env.CI,
  reporter: process.env.CI ? [['github'], ['list']] : 'list',
  use: { trace: 'off' },
  projects: [
    { name: 'chromium', use: devices['Desktop Chrome'] },
    { name: 'firefox', use: devices['Desktop Firefox'], testIgnore: CHROMIUM_ONLY },
    { name: 'webkit', use: devices['Desktop Safari'], testIgnore: CHROMIUM_ONLY },
  ],
});
