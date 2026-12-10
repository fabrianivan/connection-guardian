#!/usr/bin/env node
// Remove everything scripts/deploy.mjs created in Confluent Cloud, and nothing else.
//
//   node scripts/teardown.mjs --dry-run   # list what would be deleted, change nothing
//   node scripts/teardown.mjs --yes       # delete (cannot be undone)
//
// Order: stop the Flink statements, turn off Lightning on our topics, then drop the
// views, agent, tool, connection, model and our tables (DROP TABLE also deletes the
// Kafka topic and its schema). The hackathon source topics are never touched.
// Safe to re-run: anything already gone is reported and skipped.

import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { loadDotEnv, ROOT } from '../app/server/config.mjs';
import { splitSql, statementName, LIGHTNING } from './deploy.mjs';

const args = new Set(process.argv.slice(2));
const DRY = args.has('--dry-run');
const YES = args.has('--yes');
const env = { ...loadDotEnv(), ...process.env };
const region = env.CONFLUENT_CLOUD_REGION || 'us-east-1';

// Source data of the hackathon: read-only for this app, never dropped.
export const PROTECTED = ['flight_status', 'flight_telemetry', 'passenger_itineraries', 'passenger_state', 'flight_impact', 'passenger_recommendations', 'hotel_inventory'];

// Objects created by flink/*.sql, dropped in dependency order.
export const DROPS = [
  ['VIEW', 'hold_requests'],
  ['VIEW', 'connection_banks_live'],
  ['VIEW', 'bank_sizes'],
  ['AGENT', 'hold_or_go_agent'],
  ['TOOL', 'hub_context'],
  ['CONNECTION', 'rtce_mcp'],
  ['MODEL', 'guardian_llm'],
  ['TABLE', 'hub_kpis'],
  ['TABLE', 'passenger_outcomes'],
  ['TABLE', 'hold_decisions'],
  ['TABLE', 'connection_banks'],
  ['TABLE', 'agent_events'],
];

/** Names of every statement deploy.mjs creates (same naming function). */
export function deployedStatementNames() {
  const dir = join(ROOT, 'flink');
  return readdirSync(dir)
    .filter((f) => /^\d\d_.*\.sql$/.test(f))
    .sort()
    .flatMap((file) => splitSql(readFileSync(join(dir, file), 'utf8')).map((sql, i) => statementName(file, i + 1, sql)));
}

for (const [kind, name] of DROPS) {
  if (kind === 'TABLE' && PROTECTED.includes(name)) throw new Error(`refusing to drop protected table ${name}`);
}
for (const t of Object.keys(LIGHTNING)) if (PROTECTED.includes(t)) throw new Error(`refusing to touch protected topic ${t}`);

const GONE = /not\s*found|does\s*not\s*exist|doesn't exist|404/i;
const failures = [];

function confluent(cliArgs) {
  if (DRY) {
    console.log(`  $ confluent ${cliArgs.map((a) => (/\s/.test(a) ? JSON.stringify(a) : a)).join(' ')}`);
    return { status: 0, out: '' };
  }
  const r = spawnSync('confluent', cliArgs, { encoding: 'utf8' });
  return { status: r.status, out: `${r.stdout || ''}${r.stderr || ''}`.trim() };
}

function step(label, cliArgs) {
  const r = confluent(cliArgs);
  if (DRY) return r;
  if (r.status === 0) console.log(`  - ${label}`);
  else if (GONE.test(r.out)) console.log(`  = ${label}: already gone`);
  else {
    console.error(`  ✗ ${label}: ${r.out.split('\n').slice(-3).join(' ')}`);
    failures.push(label);
  }
  return r;
}

function main() {
  const missing = ['CONFLUENT_ENV_ID', 'CONFLUENT_CLUSTER_ID', 'FLINK_COMPUTE_POOL_ID'].filter((k) => !env[k]);
  if (missing.length && !DRY) {
    console.error(`Missing in .env: ${missing.join(', ')}`);
    process.exit(1);
  }
  const E = env.CONFLUENT_ENV_ID || '<CONFLUENT_ENV_ID>';
  const C = env.CONFLUENT_CLUSTER_ID || '<CONFLUENT_CLUSTER_ID>';
  const P = env.FLINK_COMPUTE_POOL_ID || '<FLINK_COMPUTE_POOL_ID>';
  const statements = deployedStatementNames();

  console.log(`Connection Guardian teardown${DRY ? ' (dry run)' : ''} → environment ${E}, cluster ${C}, region ${region}`);
  console.log(`\nWill delete:\n  ${statements.length} Flink statements (cg-*)\n  Lightning on: ${Object.keys(LIGHTNING).join(', ')}\n  ${DROPS.map(([k, n]) => `${k} ${n}`).join('\n  ')}`);
  console.log(`Never touched: ${PROTECTED.join(', ')}`);
  if (!DRY && !YES) {
    console.error('\nThis cannot be undone. Re-run with --yes to delete, or --dry-run to only print the commands.');
    process.exit(1);
  }
  if (!DRY) {
    const who = spawnSync('confluent', ['environment', 'describe', E, '-o', 'json'], { encoding: 'utf8' });
    if (who.status !== 0) {
      console.error(`\nCannot reach environment ${E} with the Confluent CLI (run \`confluent login --save\`):\n${(who.stderr || who.stdout).trim()}`);
      process.exit(1);
    }
  }

  console.log('\n▸ Flink statements');
  for (const name of statements) step(name, ['flink', 'statement', 'delete', name, '--cloud', 'aws', '--region', region, '--environment', E, '--force']);

  console.log('\n▸ Lightning Tables');
  for (const topic of Object.keys(LIGHTNING)) step(`Lightning off: ${topic}`, ['rtce', 'rtce-topic', 'delete', topic, '--environment', E, '--cluster', C, '--force']);

  console.log('\n▸ Flink objects');
  DROPS.forEach(([kind, name], i) => {
    const ifExists = kind === 'TABLE' || kind === 'VIEW' || kind === 'MODEL' ? 'IF EXISTS ' : '';
    const sql = `DROP ${kind} ${ifExists}\`${name}\``;
    const stmt = `cg-teardown-${String(i + 1).padStart(2, '0')}-${kind.toLowerCase()}-${name}`.replace(/_/g, '-');
    const r = step(`${kind} ${name}`, ['flink', 'statement', 'create', stmt, '--sql', sql, '--compute-pool', P, '--environment', E, '--database', C, '--wait']);
    // The DROP statement itself is a resource too: remove it once it has run.
    if (!DRY && r.status !== undefined) confluent(['flink', 'statement', 'delete', stmt, '--cloud', 'aws', '--region', region, '--environment', E, '--force']);
  });

  if (failures.length) {
    console.error(`\n${failures.length} step(s) failed: ${failures.join('; ')}`);
    process.exit(2);
  }
  console.log(DRY ? '\nDry run only: nothing was deleted.' : '\nDone. Not removed (you created them yourself): the Flink compute pool and the Global API key.');
}

if (process.argv[1] && import.meta.url.endsWith(process.argv[1].split('/').pop())) main();
