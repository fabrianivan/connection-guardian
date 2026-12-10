#!/usr/bin/env node
// Create (or reuse) the Confluent Cloud resources Connection Guardian runs on, and write .env.
//
//   node scripts/provision.mjs --environment env-xxxxx [--region us-east-1]
//
// Creates, if missing: a Basic Kafka cluster and a Flink compute pool named "connection-guardian"
// on AWS, and a Global API key (used by the agent's MCP tool and by the dashboard for Lightning
// Tables). The key secret goes straight into .env and is never printed.
// Needs `confluent login`. Costs money (or trial credit): run scripts/teardown.mjs --infra to remove.

import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { loadDotEnv, ROOT } from '../app/server/config.mjs';

export const NAME = 'connection-guardian';
const argv = process.argv.slice(2);
const opt = (k, d) => argv.find((a) => a.startsWith(`--${k}=`))?.split('=')[1] ?? (argv.includes(`--${k}`) ? argv[argv.indexOf(`--${k}`) + 1] : d);

function cli(args, { json = true } = {}) {
  const r = spawnSync('confluent', [...args, ...(json ? ['-o', 'json'] : [])], { encoding: 'utf8' });
  if (r.status !== 0) throw new Error(`confluent ${args.slice(0, 3).join(' ')} failed: ${(r.stderr || r.stdout).trim()}`);
  return json ? JSON.parse(r.stdout || 'null') : r.stdout;
}

/** Rewrite .env from .env.example, keeping existing values and setting the given ones. */
export function writeEnv(values, { path = join(ROOT, '.env'), example = join(ROOT, '.env.example') } = {}) {
  const current = loadDotEnv(path);
  const merged = { ...current, ...values };
  const lines = readFileSync(example, 'utf8').split('\n').map((line) => {
    const m = line.match(/^([A-Z_][A-Z0-9_]*)=/);
    if (!m || merged[m[1]] === undefined || merged[m[1]] === '') return line;
    return `${m[1]}=${merged[m[1]]}`;
  });
  writeFileSync(path, lines.join('\n'), { mode: 0o600 });
}

function main() {
  const env = loadDotEnv();
  const environment = opt('environment', env.CONFLUENT_ENV_ID);
  const region = opt('region', env.CONFLUENT_CLOUD_REGION || 'us-east-1');
  if (!environment) throw new Error('Pass --environment env-xxxxx');
  const org = cli(['organization', 'describe']);
  console.log(`Organization ${org.name} (${org.id}), environment ${environment}, AWS ${region}`);

  let cluster = (cli(['kafka', 'cluster', 'list', '--environment', environment]) || []).find((c) => c.name === NAME);
  if (cluster) console.log(`  = Kafka cluster ${cluster.id} already exists`);
  else {
    cluster = cli(['kafka', 'cluster', 'create', NAME, '--cloud', 'aws', '--region', region, '--type', 'basic', '--environment', environment]);
    console.log(`  + Kafka cluster ${cluster.id} (Basic, single-zone)`);
  }

  let pool = (cli(['flink', 'compute-pool', 'list', '--environment', environment]) || []).find((p) => p.name === NAME);
  if (pool) console.log(`  = Flink compute pool ${pool.id} already exists`);
  else {
    pool = cli(['flink', 'compute-pool', 'create', NAME, '--cloud', 'aws', '--region', region, '--max-cfu', '10', '--environment', environment]);
    console.log(`  + Flink compute pool ${pool.id} (max 10 CFU)`);
  }

  const values = {
    CONFLUENT_ORG_ID: org.id,
    CONFLUENT_ENV_ID: environment,
    CONFLUENT_CLUSTER_ID: cluster.id,
    CONFLUENT_CLOUD_REGION: region,
    FLINK_COMPUTE_POOL_ID: pool.id,
  };
  if (env.CONFLUENT_GLOBAL_API_KEY && env.CONFLUENT_GLOBAL_API_SECRET) console.log('  = Global API key already in .env');
  else {
    const key = cli(['api-key', 'create', '--resource', 'global', '--description', `${NAME} hackathon app (scheduled for deletion)`]);
    values.CONFLUENT_GLOBAL_API_KEY = key.api_key ?? key.key;
    values.CONFLUENT_GLOBAL_API_SECRET = key.api_secret ?? key.secret;
    if (!values.CONFLUENT_GLOBAL_API_KEY || !values.CONFLUENT_GLOBAL_API_SECRET) throw new Error(`Unexpected api-key output fields: ${Object.keys(key).join(', ')}`);
    console.log(`  + Global API key ${values.CONFLUENT_GLOBAL_API_KEY} (secret written to .env only)`);
  }
  writeEnv(values);
  console.log(`\nWrote .env${existsSync(join(ROOT, '.env')) ? '' : ' (new)'}. Next: wait for the cluster to be UP, then npm run seed && npm run deploy`);
}

if (process.argv[1] && import.meta.url.endsWith(process.argv[1].split('/').pop())) {
  try {
    main();
  } catch (e) {
    console.error(e.message);
    process.exit(1);
  }
}
