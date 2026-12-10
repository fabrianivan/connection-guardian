#!/usr/bin/env node
// Deploy Connection Guardian to Confluent Cloud.
//
//   node scripts/deploy.mjs --dry-run   # print every statement (secrets masked), change nothing
//   node scripts/deploy.mjs             # create Flink statements, then enable Lightning Tables
//   node scripts/deploy.mjs --only=lightning   # just enable Lightning Tables
//
// Needs: `confluent login`, a Flink compute pool, and the values in .env (see .env.example).
// Re-runnable: statements that already exist and are RUNNING or COMPLETED are skipped.

import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { TRANSIENT } from './cc.mjs';
import { loadDotEnv, ROOT } from '../app/server/config.mjs';

const args = new Set(process.argv.slice(2));
const DRY = args.has('--dry-run');
const only = [...args].find((a) => a.startsWith('--only='))?.split('=')[1];
const env = { ...loadDotEnv(), ...process.env };

export const LIGHTNING = {
  connection_banks: 'At-risk connecting-passenger banks at SFO: one row per outbound|inbound flight pair with pax, connection_min and hold_needed_min. Filter by outbound_flight_id to get every at-risk bank for a flight.',
  hold_decisions: 'Latest Hold-or-Go decision per outbound flight (key = flight id) from the hold_or_go_agent Streaming Agent, with costs, rationale and passenger messages.',
  passenger_outcomes: 'What each at-risk connecting passenger (key = passenger id) should be told now: protected by a hold, escorted, or rebooked with flight and hotel.',
  hub_kpis: 'Running totals of Hold-or-Go decisions for the SFO hub (key = SFO): holds, passengers protected, rooms to block, cost avoided.',
  agent_events: 'Step-by-step trace of the hold_or_go_agent (prompts, tool calls, tool responses, model responses). Filter by request_id, order by iteration.',
};

const region = env.CONFLUENT_CLOUD_REGION || 'us-east-1';
const vars = {
  GUARDIAN_MODEL: env.GUARDIAN_MODEL || 'anthropic.claude-sonnet-4-6',
  RTCE_MCP_ENDPOINT:
    env.RTCE_MCP_ENDPOINT ||
    (env.CONFLUENT_ORG_ID
      ? `https://mcp.${region}.aws.confluent.cloud/mcp/v1/context-engine/organizations/${env.CONFLUENT_ORG_ID}/environments/${env.CONFLUENT_ENV_ID}/kafka-clusters/${env.CONFLUENT_CLUSTER_ID}`
      : ''),
  CONFLUENT_GLOBAL_API_KEY: env.CONFLUENT_GLOBAL_API_KEY || '',
  CONFLUENT_GLOBAL_API_SECRET: env.CONFLUENT_GLOBAL_API_SECRET || '',
};
const SECRETS = [vars.CONFLUENT_GLOBAL_API_SECRET].filter(Boolean);

/** Split a SQL script into statements: strips -- comments, keeps /*+ hints *\/, respects quotes. */
export function splitSql(text) {
  const out = [];
  let cur = '';
  let i = 0;
  let quote = null;
  while (i < text.length) {
    const c = text[i];
    const n = text[i + 1];
    if (quote) {
      cur += c;
      if (c === quote) {
        if (n === quote) {
          cur += n;
          i += 2;
          continue;
        }
        quote = null;
      }
      i++;
      continue;
    }
    if (c === "'" || c === '`' || c === '"') {
      quote = c;
      cur += c;
      i++;
      continue;
    }
    if (c === '-' && n === '-') {
      while (i < text.length && text[i] !== '\n') i++;
      continue;
    }
    if (c === '/' && n === '*') {
      const end = text.indexOf('*/', i + 2);
      const block = text.slice(i, end + 2);
      if (block.startsWith('/*+')) cur += block; // optimizer hint: keep
      i = end + 2;
      continue;
    }
    if (c === ';') {
      if (cur.trim()) out.push(cur.trim());
      cur = '';
      i++;
      continue;
    }
    cur += c;
    i++;
  }
  if (cur.trim()) out.push(cur.trim());
  return out;
}

export function fill(sql, values) {
  return sql.replace(/\$\{([A-Z_]+)\}/g, (_, k) => {
    if (!(k in values)) throw new Error(`Unknown placeholder \${${k}}`);
    return String(values[k]).replaceAll("'", "''");
  });
}

const mask = (s) => SECRETS.reduce((acc, sec) => acc.replaceAll(sec, '****'), s);

function confluent(cliArgs, { allowFail = false } = {}) {
  const shown = mask(cliArgs.map((a) => (/\s/.test(a) ? JSON.stringify(a.length > 120 ? `${a.slice(0, 117)}...` : a) : a)).join(' '));
  if (DRY) {
    console.log(`  $ confluent ${shown}`);
    return { status: 0, stdout: '', stderr: '' };
  }
  let r;
  for (let attempt = 1; ; attempt++) {
    r = spawnSync('confluent', cliArgs, { encoding: 'utf8', timeout: 300000 });
    // Network hiccups (TLS handshake timeout, connection reset, token refresh) are retried;
    // anything else, including "not found", is the real answer.
    if (r.status === 0 || attempt >= 5 || !TRANSIENT.test(`${r.stderr}${r.stdout}${r.error?.message || ''}`)) break;
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5000 * attempt);
  }
  if (r.status !== 0 && !allowFail) {
    console.error(`  ✗ confluent ${shown}\n${mask(r.stderr || r.stdout)}`);
    process.exit(1);
  }
  return r;
}

export function statementName(file, idx, sql) {
  const kind = sql.match(/^\s*(CREATE\s+(?:MODEL|CONNECTION|TOOL|AGENT|TABLE|VIEW)|INSERT\s+INTO)\s+(?:IF\s+NOT\s+EXISTS\s+)?`?([\w.]+)/i);
  const what = kind ? `${/^INSERT/i.test(kind[1]) ? 'insert' : kind[1].split(/\s+/).pop()}-${kind[2]}` : `stmt-${idx}`;
  return `cg-${file.slice(0, 2)}-${idx}-${what}`.toLowerCase().replace(/[^a-z0-9-]/g, '-').slice(0, 72);
}

function requireEnv(keys) {
  const missing = keys.filter((k) => !env[k]);
  if (missing.length && !DRY) {
    console.error(`Missing in .env: ${missing.join(', ')}`);
    process.exit(1);
  }
}

function deployFlink() {
  requireEnv(['CONFLUENT_ENV_ID', 'CONFLUENT_CLUSTER_ID', 'FLINK_COMPUTE_POOL_ID', 'CONFLUENT_GLOBAL_API_KEY', 'CONFLUENT_GLOBAL_API_SECRET']);
  if (!vars.RTCE_MCP_ENDPOINT && !DRY) {
    console.error('Set CONFLUENT_ORG_ID (or RTCE_MCP_ENDPOINT) so the agent can reach the Real-Time Context Engine.');
    process.exit(1);
  }
  const dir = join(ROOT, 'flink');
  const files = readdirSync(dir).filter((f) => /^\d\d_.*\.sql$/.test(f)).sort();
  for (const file of files) {
    console.log(`\n▸ ${file}`);
    splitSql(readFileSync(join(dir, file), 'utf8')).forEach((raw, i) => {
      const sql = fill(raw, vars);
      const name = statementName(file, i + 1, sql);
      const head = mask(sql.replace(/\s+/g, ' ')).slice(0, 110);
      if (!DRY) {
        const existing = confluent(['flink', 'statement', 'describe', name, '--cloud', 'aws', '--region', region, '--environment', env.CONFLUENT_ENV_ID, '-o', 'json'], { allowFail: true });
        if (existing.status !== 0 && !/not\s*found|does\s*not\s*exist|404/i.test(`${existing.stderr}${existing.stdout}`)) {
          console.error(`  ✗ cannot tell whether ${name} exists:\n${mask(existing.stderr || existing.stdout)}`);
          process.exit(1);
        }
        if (existing.status === 0) {
          const status = (() => { try { return JSON.parse(existing.stdout).status; } catch { return ''; } })();
          if (/RUNNING|COMPLETED/i.test(status)) {
            console.log(`  = ${name} already ${status}, skipped`);
            return;
          }
          confluent(['flink', 'statement', 'delete', name, '--cloud', 'aws', '--region', region, '--environment', env.CONFLUENT_ENV_ID, '--force'], { allowFail: true });
        }
      }
      console.log(`  + ${name}: ${head}${head.length >= 110 ? '…' : ''}`);
      const isInsert = /^\s*INSERT\s+INTO/i.test(sql);
      confluent([
        'flink', 'statement', 'create', name,
        '--sql', sql,
        '--compute-pool', env.FLINK_COMPUTE_POOL_ID || '<FLINK_COMPUTE_POOL_ID>',
        '--environment', env.CONFLUENT_ENV_ID || '<CONFLUENT_ENV_ID>',
        '--database', env.CONFLUENT_CLUSTER_ID || '<CONFLUENT_CLUSTER_ID>',
        ...(env.FLINK_SERVICE_ACCOUNT ? ['--service-account', env.FLINK_SERVICE_ACCOUNT] : []),
        // DDL finishes in seconds; INSERTs keep running, so only wait for them to start.
        ...(isInsert ? [] : ['--wait']),
      ]);
      // A table or view created a moment ago can still be invisible to the next statement on a
      // fresh cluster ("does not exist"): give the catalog a few seconds after each DDL.
      if (!DRY && !isInsert) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 8000);
    });
  }
}

function enableLightning() {
  requireEnv(['CONFLUENT_ENV_ID', 'CONFLUENT_CLUSTER_ID']);
  console.log('\n▸ Lightning Tables');
  for (const [topic, description] of Object.entries(LIGHTNING)) {
    const r = confluent([
      'rtce', 'rtce-topic', 'create', '--cloud', 'aws', '--region', region,
      '--environment', env.CONFLUENT_ENV_ID || '<CONFLUENT_ENV_ID>', '--cluster', env.CONFLUENT_CLUSTER_ID || '<CONFLUENT_CLUSTER_ID>',
      '--topic-name', topic, '--description', description,
    ], { allowFail: true });
    if (r.status === 0) console.log(`  + ${topic}`);
    else if (/already|exists|409/i.test(`${r.stderr}${r.stdout}`)) console.log(`  = ${topic} already enabled`);
    else console.error(`  ✗ ${topic}: ${mask(r.stderr || r.stdout).trim()}`);
  }
  console.log('  Lightning Tables take a few minutes to become Active: confluent rtce rtce-topic list');
}

if (process.argv[1] && import.meta.url.endsWith(process.argv[1].split('/').pop())) {
  console.log(`Connection Guardian deploy${DRY ? ' (dry run)' : ''} → region ${region}`);
  if (!only || only === 'flink') deployFlink();
  if (!only || only === 'lightning') enableLightning();
  console.log('\nDone. Start the dashboard: npm start');
}
