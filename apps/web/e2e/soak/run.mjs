// Loads soak.ts through Vite, which compiles it and resolves the packages to their source.
import { fileURLToPath } from 'node:url';

import { createServer } from 'vite';

const vite = await createServer({
  configFile: fileURLToPath(new URL('../../vite.config.ts', import.meta.url)),
  server: { middlewareMode: true, watch: null, hmr: false, ws: false },
  appType: 'custom',
  optimizeDeps: { noDiscovery: true },
});
const { main } = await vite.ssrLoadModule('/e2e/soak/soak.ts');
await main(process.argv.slice(3));
