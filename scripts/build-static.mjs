// Builds the dashboard as a static site (what Vercel serves): app/public + app/shared in dist/,
// with index.html marked so the browser runs the hub simulator itself. No server, no credentials.
//
//   node scripts/build-static.mjs            # hub CGK
//   HUB=SFO node scripts/build-static.mjs

import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { ROOT } from '../app/server/config.mjs';
import { HUBS } from '../app/shared/hub.mjs';

const hub = String(process.env.HUB || 'CGK').toUpperCase();
if (!HUBS[hub]) throw new Error(`Unknown HUB ${hub}; one of ${Object.keys(HUBS).join(', ')}`);

const out = process.env.OUT_DIR ? resolve(process.env.OUT_DIR) : join(ROOT, 'dist');
rmSync(out, { recursive: true, force: true });
mkdirSync(out, { recursive: true });
cpSync(join(ROOT, 'app', 'public'), out, { recursive: true });
cpSync(join(ROOT, 'app', 'shared'), join(out, 'shared'), { recursive: true });

const indexPath = join(out, 'index.html');
const html = readFileSync(indexPath, 'utf8');
const marked = html
  .replace('<meta charset="utf-8" />', `<meta charset="utf-8" />\n  <meta name="cg-static-hub" content="${hub}" />`)
  .replace(/<title>Connection Guardian · \w+ Hold-or-Go<\/title>/, `<title>Connection Guardian · ${hub} Hold-or-Go</title>`);
if (!marked.includes('cg-static-hub')) throw new Error('index.html has no charset meta to mark after');
writeFileSync(indexPath, marked);
console.log(`Static dashboard for ${hub} in dist/`);
