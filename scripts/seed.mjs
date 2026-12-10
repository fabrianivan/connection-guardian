#!/usr/bin/env node
// Prepare a fresh cluster (no hackathon topics) for Connection Guardian:
//   1. a Kafka API key for the connector (written to .env)
//   2. the Datagen Source connector "partner-hotel-availability" -> partner_hotel_feed
//   3. the source tables (flink/seed/01_sources.sql) and the hotel_inventory statement (02)
//   4. Lightning Tables on the source topics the agent and the dashboard read
// Then start the flight feed (npm run feed) and deploy the agent (npm run deploy).
//
//   node scripts/seed.mjs [--dry-run]

import { readFileSync, writeFileSync, unlinkSync, mkdtempSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { ROOT } from '../app/server/config.mjs';
import { splitSql, statementName } from './deploy.mjs';
import { writeEnv } from './provision.mjs';
import { getEnv, makeCli, flinkOps, sleep } from './cc.mjs';

export const SOURCE_LIGHTNING = {
  flight_status: 'Schedule and live status of every RA Airlines flight touching SFO (key = flight id): origin, destination, scheduled/estimated departure and arrival (UTC), status.',
  flight_telemetry: 'Latest position of each airborne flight (key = flight id): stage (HOLDING means circling until hold_ends_at), distance_to_go_nm, ground speed, as_of.',
  passenger_state: 'Each connecting passenger at SFO (key = passenger id): inbound and connecting flight, connection_minutes and risk (HIGH = connection under 45 minutes).',
  hotel_inventory: 'Partner hotel availability near SFO (key = hotel name): available_rooms and nightly_rate, from the partner availability feed.',
};
export const CONNECTOR = 'partner-hotel-availability';
const HOTEL_TOPIC = 'partner_hotel_feed';

const DRY = process.argv.includes('--dry-run');

async function main() {
  let env = getEnv();
  const missing = ['CONFLUENT_ENV_ID', 'CONFLUENT_CLUSTER_ID', 'FLINK_COMPUTE_POOL_ID'].filter((k) => !env[k]);
  if (missing.length && !DRY) throw new Error(`Missing in .env: ${missing.join(', ')} (run scripts/provision.mjs first)`);
  const E = ['--environment', env.CONFLUENT_ENV_ID];
  const C = ['--cluster', env.CONFLUENT_CLUSTER_ID];
  let cli = makeCli({ dry: DRY, secrets: [env.KAFKA_API_SECRET, env.CONFLUENT_GLOBAL_API_SECRET] });

  console.log('▸ Kafka API key for the connector');
  if (env.KAFKA_API_KEY && env.KAFKA_API_SECRET) console.log('  = already in .env');
  else if (!DRY) {
    const k = cli(['api-key', 'create', '--resource', env.CONFLUENT_CLUSTER_ID, ...E, '--description', 'connection-guardian Datagen connector (scheduled for deletion)'], { json: true }).data;
    const cluster = cli(['kafka', 'cluster', 'describe', env.CONFLUENT_CLUSTER_ID, ...E], { json: true }).data;
    writeEnv({ KAFKA_API_KEY: k.api_key ?? k.key, KAFKA_API_SECRET: k.api_secret ?? k.secret, KAFKA_REST_ENDPOINT: cluster.rest_endpoint });
    env = getEnv();
    cli = makeCli({ secrets: [env.KAFKA_API_SECRET, env.CONFLUENT_GLOBAL_API_SECRET] });
    console.log(`  + ${env.KAFKA_API_KEY} (secret written to .env only); waiting 60 s for it to propagate`);
    await sleep(60000);
  }

  console.log(`\n▸ Topic ${HOTEL_TOPIC} + Datagen Source connector ${CONNECTOR}`);
  const t = cli(['kafka', 'topic', 'create', HOTEL_TOPIC, ...C, ...E, '--partitions', '1'], { allowFail: true });
  console.log(t.status === 0 ? `  + topic ${HOTEL_TOPIC}` : /already exists/i.test(t.out) ? `  = topic ${HOTEL_TOPIC} exists` : `  ! topic: ${t.out}`);
  const existing = DRY ? [] : cli(['connect', 'cluster', 'list', ...C, ...E], { json: true }).data || [];
  if (existing.some((c) => c.name === CONNECTOR)) console.log(`  = connector ${CONNECTOR} exists`);
  else {
    const config = readFileSync(join(ROOT, 'connectors', 'partner-hotel-datagen.json'), 'utf8')
      .replace('${KAFKA_API_KEY}', env.KAFKA_API_KEY || '<KAFKA_API_KEY>')
      .replace('${KAFKA_API_SECRET}', env.KAFKA_API_SECRET || '<KAFKA_API_SECRET>');
    const dir = mkdtempSync(join(tmpdir(), 'cg-'));
    const file = join(dir, 'connector.json');
    writeFileSync(file, config, { mode: 0o600 });
    try {
      for (let attempt = 1; ; attempt++) {
        const r = cli(['connect', 'cluster', 'create', '--config-file', file, ...C, ...E], { allowFail: true });
        if (r.status === 0) {
          console.log(`  + connector ${CONNECTOR}`);
          break;
        }
        if (attempt >= 4) throw new Error(`connector create failed: ${r.out}`);
        console.log(`  … connector create failed (${r.out.split('\n').pop()}), retrying in 30 s`);
        await sleep(30000);
      }
    } finally {
      unlinkSync(file);
    }
  }
  if (!DRY) {
    process.stdout.write('  waiting for the connector to run and register its schema');
    for (let i = 0; i < 60; i++) {
      const list = cli(['connect', 'cluster', 'list', ...C, ...E], { json: true, allowFail: true }).data || [];
      const c = list.find((x) => x.name === CONNECTOR);
      if (c && /RUNNING/i.test(c.status)) break;
      if (c && /FAILED/i.test(c.status)) throw new Error(`connector ${CONNECTOR} FAILED: run confluent connect cluster describe ${c.id}`);
      process.stdout.write('.');
      await sleep(10000);
    }
    console.log(' running');
    await sleep(20000);
  }

  console.log('\n▸ Flink: source tables and the hotel_inventory statement');
  const flink = flinkOps(cli, env);
  for (const file of ['01_sources.sql', '02_hotel_feed.sql']) {
    const stmts = splitSql(readFileSync(join(ROOT, 'flink', 'seed', file), 'utf8'));
    for (const [i, sql] of stmts.entries()) {
      const name = statementName(file, i + 1, sql).replace(/^cg-/, 'cg-seed-');
      const isInsert = /^\s*INSERT/i.test(sql);
      if (!DRY) {
        const s = flink.describe(name);
        if (s?.status === 'UNKNOWN') throw new Error(`cannot tell whether ${name} exists: ${s.detail}`);
        if (s && /RUNNING|COMPLETED/.test(s.status)) {
          console.log(`  = ${name} already ${s.status}`);
          continue;
        }
        if (s) flink.remove(name);
      }
      for (let attempt = 1; ; attempt++) {
        flink.create(name, sql, { wait: !isInsert });
        if (DRY) break;
        const s = await flink.waitFor(name, isInsert ? /RUNNING/ : /COMPLETED/);
        if (/RUNNING|COMPLETED/.test(s.status)) {
          console.log(`  + ${name} ${s.status}`);
          break;
        }
        // partner_hotel_feed appears as a Flink table once the connector has registered its schema.
        if (attempt < 6 && /partner_hotel_feed|not found|does not exist/i.test(s.detail)) {
          console.log(`  … ${name}: ${s.detail.slice(0, 120)}; retrying in 20 s`);
          flink.remove(name);
          await sleep(20000);
          continue;
        }
        throw new Error(`${name} ${s.status}: ${s.detail}`);
      }
    }
  }

  console.log('\n▸ Lightning Tables on the source topics');
  for (const [topic, description] of Object.entries(SOURCE_LIGHTNING)) {
    const r = cli(['rtce', 'rtce-topic', 'create', '--cloud', 'aws', '--region', env.CONFLUENT_CLOUD_REGION || 'us-east-1', ...E, ...C, '--topic-name', topic, '--description', description], { allowFail: true });
    console.log(r.status === 0 ? `  + ${topic}` : /already|exists|409/i.test(r.out) ? `  = ${topic} already enabled` : `  ! ${topic}: ${r.out.split('\n').pop()}`);
  }
  console.log('\nDone. Next: npm run feed (streams flights and passengers), then npm run deploy.');
}

if (process.argv[1] && import.meta.url.endsWith(process.argv[1].split('/').pop())) {
  main().catch((e) => {
    console.error(`\n✗ ${e.message}`);
    process.exit(1);
  });
}
