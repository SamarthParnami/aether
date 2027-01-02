// `yarn check:sdk-size` fails when what an app downloads for the SDK outgrows its limit. Every student
// downloads it, often on a phone, so growth should be a decision: raise a limit here, and say in the
// pull request what the bytes buy. Run `yarn build` first.
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';

import { rolldown } from 'rolldown';

/** In kB, gzip. The design's goal for a web app with hooks is 35. */
const LIMITS = [
  { packages: ['@aether-rt/client'], kB: 30 },
  { packages: ['@aether-rt/client', '@aether-rt/react'], kB: 34 },
  { packages: ['@aether-rt/react-native'], kB: 36 },
];

/** Everything these packages export, minified and compressed, in kB. React is left out. */
export async function gzipKB(...packages) {
  const code = packages.map((p) => `export * from '${p}';`).join('\n');
  const entry = {
    name: 'entry',
    resolveId: (id) => (id === 'entry' ? id : null),
    load: (id) => (id === 'entry' ? code : null),
  };
  const bundle = await rolldown({
    input: 'entry',
    plugins: [entry],
    external: [/^react(-native)?(\/|$)/],
    onLog(_, { code, message }) {
      if (code === 'UNRESOLVED_IMPORT') throw new Error(message); // it would count as nothing
      // The rest is a warning about every 'use client'.
    },
  });
  const { output } = await bundle.generate({ format: 'es', minify: true });
  await bundle.close();
  return gzipSync(output.map((chunk) => chunk.code).join('')).length / 1000;
}

if (process.argv[1] === fileURLToPath(import.meta.url))
  for (const { packages, kB } of LIMITS) {
    const size = await gzipKB(...packages);
    const tooBig = size > kB;
    console.log(
      `${tooBig ? 'TOO BIG  ' : ''}${packages.join(' + ')}: ${size.toFixed(1)} kB gzip, limit ${kB} kB`,
    );
    if (tooBig) process.exitCode = 1;
  }
