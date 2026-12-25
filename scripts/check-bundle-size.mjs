// Fails when the web app's JavaScript outgrows its budget. Every student downloads it, often on a
// phone, so growth should be a decision. Run `yarn workspace @aether/web build` first.
import { readdirSync, readFileSync } from 'node:fs';
import { gzipSync } from 'node:zlib';

const BUDGET_KB = 110; // gzip; about 99 when this was set, most of it React
const dir = new URL('../apps/web/dist/assets/', import.meta.url);
const files = readdirSync(dir).filter((f) => f.endsWith('.js'));
if (files.length === 0) throw new Error('no built JavaScript found');
const kb = files.reduce((n, f) => n + gzipSync(readFileSync(new URL(f, dir))).length, 0) / 1000;
console.log(`JavaScript: ${kb.toFixed(1)} kB gzip, budget ${BUDGET_KB} kB`);
if (kb > BUDGET_KB) process.exit(1);
