import { defineConfig, devices } from '@playwright/test';

const NODE = '**/node/*.spec.ts'; // the SDK alone, in Node: no browser needed
const PHONE = '**/phone/*.spec.ts'; // the sample app: needs an emulator, see examples/phone
// The packed packages and the docs, in a project of their own; needs npm's registry.
const OUTSIDE = '**/outside/*.spec.ts';
const NO_PAGE = [NODE, PHONE, OUTSIDE];
const CHROMIUM_ONLY = ['**/hidden.spec.ts', '**/leak.spec.ts'];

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
    { name: 'node', testMatch: NODE },
    // Each packs the packages of this checkout, so one at a time.
    { name: 'outside', use: devices['Desktop Chrome'], testMatch: OUTSIDE, workers: 1 },
    { name: 'chromium', use: devices['Desktop Chrome'], testIgnore: NO_PAGE },
    {
      name: 'firefox',
      use: devices['Desktop Firefox'],
      testIgnore: [...NO_PAGE, ...CHROMIUM_ONLY],
    },
    { name: 'webkit', use: devices['Desktop Safari'], testIgnore: [...NO_PAGE, ...CHROMIUM_ONLY] },
    // One phone, so one test at a time. A second try is only for a test in which iOS ended the app: see its
    // fixtures. Any other fails at once.
    ...(process.env.AETHER_PHONE
      ? [{ name: 'phone', testMatch: PHONE, workers: 1, retries: 1 }]
      : []),
  ],
});
