import { fileURLToPath } from 'node:url';

import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

const src = (pkg: string) =>
  fileURLToPath(new URL(`../../packages/${pkg}/src/index.ts`, import.meta.url));

// The page and the API share one origin, as they would behind a load balancer.
const proxy = {
  '/v1': { target: process.env.AETHER_SERVER ?? 'http://127.0.0.1:8080', ws: true },
};

export default defineConfig({
  root: fileURLToPath(new URL('.', import.meta.url)),
  plugins: [react()],
  // Packages resolve to source, so a change in the SDK shows up without a build.
  resolve: {
    alias: {
      '@aether-rt/protocol': src('protocol'),
      '@aether-rt/client': src('client'),
      '@aether-rt/react': src('react'),
    },
  },
  server: { proxy },
  preview: { proxy },
});
