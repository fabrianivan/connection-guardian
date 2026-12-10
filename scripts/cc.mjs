// Small helpers around the Confluent CLI shared by seed.mjs and feed.mjs.
import { spawnSync } from 'node:child_process';
import { loadDotEnv } from '../app/server/config.mjs';

export const TRANSIENT = /TLS handshake timeout|connection reset|no route to host|i\/o timeout|timed? ?out|unexpected EOF|expired token|access_tokens|ETIMEDOUT|ECONNRESET|503|502|504/i;
export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export const getEnv = () => ({ ...loadDotEnv(), ...process.env });

/** confluent(...) runner that masks secrets in anything it prints or throws. */
export function makeCli({ dry = false, secrets = [] } = {}) {
  const mask = (s) => secrets.filter(Boolean).reduce((acc, x) => acc.replaceAll(x, '****'), String(s));
  const show = (args) => mask(args.map((a) => (/\s/.test(a) ? JSON.stringify(a.length > 100 ? `${a.slice(0, 97)}...` : a) : a)).join(' '));
  const cli = (args, { json = false, allowFail = false } = {}) => {
    if (dry) {
      console.log(`  $ confluent ${show(args)}`);
      return { status: 0, out: '', data: null };
    }
    let r;
    for (let attempt = 1; ; attempt++) {
      // A stalled call fails instead of hanging; network hiccups are retried.
      r = spawnSync('confluent', [...args, ...(json ? ['-o', 'json'] : [])], { encoding: 'utf8', maxBuffer: 64 << 20, timeout: 240000 });
      if (r.status === 0 || attempt >= 5 || !TRANSIENT.test(`${r.stderr}${r.stdout}${r.error?.message || ''}`)) break;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5000 * attempt);
    }
    const out = mask(`${r.stdout || ''}${r.stderr || ''}`.trim());
    let data = null;
    if (json && r.status === 0) {
      try {
        data = JSON.parse(r.stdout);
      } catch {
        data = null;
      }
    }
    if (r.status !== 0 && !allowFail) throw new Error(`confluent ${show(args)} failed:\n${out}`);
    return { status: r.status, out, data };
  };
  cli.mask = mask;
  return cli;
}

/** Flink statement helpers bound to one environment / pool / database. */
export function flinkOps(cli, env) {
  const where = ['--environment', env.CONFLUENT_ENV_ID];
  const region = ['--cloud', 'aws', '--region', env.CONFLUENT_CLOUD_REGION || 'us-east-1'];
  const describe = (name) => {
    const r = cli(['flink', 'statement', 'describe', name, ...region, ...where], { json: true, allowFail: true });
    if (r.status !== 0 && !/not\s*found|does\s*not\s*exist|404/i.test(r.out)) return { status: 'UNKNOWN', detail: r.out.slice(0, 300) };
    if (r.status !== 0) return null;
    const d = r.data || {};
    return { status: String(d.status || d.phase || ''), detail: String(d.status_detail || d.detail || '') };
  };
  const create = (name, sql, { wait = false } = {}) =>
    cli(['flink', 'statement', 'create', name, '--sql', sql, '--compute-pool', env.FLINK_COMPUTE_POOL_ID, ...where, '--database', env.CONFLUENT_CLUSTER_ID, ...(wait ? ['--wait'] : [])], { allowFail: true });
  const remove = (name) => cli(['flink', 'statement', 'delete', name, ...region, ...where, '--force'], { allowFail: true });
  /** Poll until the statement reaches one of the states in `until` (regex) or FAILED. */
  const waitFor = async (name, until = /COMPLETED/, timeoutMs = 240000) => {
    const t0 = Date.now();
    for (;;) {
      const s = describe(name);
      if (s && until.test(s.status)) return s;
      if (s && /FAILED|FAILING|STOPPED/.test(s.status)) return s;
      if (Date.now() - t0 > timeoutMs) return s || { status: 'TIMEOUT', detail: '' };
      await sleep(3000);
    }
  };
  return { describe, create, remove, waitFor };
}

/** Escape a value as a Flink SQL literal of the given column type. */
export function sqlLiteral(value, type) {
  const t = type.toUpperCase();
  if (value === null || value === undefined || value === '') return `CAST(NULL AS ${type})`;
  if (t.startsWith('STRING') || t.startsWith('VARCHAR')) return `'${String(value).replaceAll("'", "''")}'`;
  if (t.startsWith('TIMESTAMP')) {
    const s = String(value);
    if (!/^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(\.\d+)?$/.test(s)) throw new Error(`bad timestamp ${s}`);
    return `CAST(TIMESTAMP '${s}' AS ${type})`;
  }
  const n = Number(value);
  if (!Number.isFinite(n)) throw new Error(`bad number ${value} for ${type}`);
  return `CAST(${t.startsWith('INT') || t.startsWith('BIGINT') ? Math.round(n) : n} AS ${type})`;
}

/** Parse `CREATE TABLE IF NOT EXISTS name ( `col` TYPE ...` blocks into {table: [[col, type], ...]}. */
export function tableColumns(sqlText) {
  const out = {};
  for (const m of sqlText.matchAll(/CREATE TABLE IF NOT EXISTS (\w+) \(([\s\S]*?)\n\)/g)) {
    out[m[1]] = [...m[2].matchAll(/^\s*`(\w+)`\s+([A-Z]+(?:\(\d+(?:,\s*\d+)?\))?)/gm)].map((c) => [c[1], c[2]]);
  }
  return out;
}
