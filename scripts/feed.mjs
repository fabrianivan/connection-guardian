#!/usr/bin/env node
// Stream the SFO hub simulator into a fresh cluster: flight_status, flight_telemetry,
// passenger_itineraries and passenger_state. Values are Avro, encoded against the schemas
// Flink registered for those tables (flink/seed/01_sources.sql), with the Schema Registry
// wire format; keys are raw UTF-8 like the tables declare. Records go through the cluster's
// Kafka REST API. Each --interval it sends only the rows that changed.
//
//   node scripts/feed.mjs [--minutes 60] [--interval 10] [--seed 7] [--dry-run]
//
// Needs in .env: KAFKA_REST_ENDPOINT, KAFKA_API_KEY/SECRET (written by seed.mjs), CONFLUENT_ENV_ID.
// hotel_inventory is not fed from here: the Datagen Source connector provides it.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { ROOT } from '../app/server/config.mjs';
import { HubSim } from '../app/shared/sim.mjs';
import { formatTs } from '../app/shared/hub.mjs';
import { getEnv, makeCli, tableColumns, sleep } from './cc.mjs';

const argv = process.argv.slice(2);
const num = (k, d) => {
  const i = argv.indexOf(`--${k}`);
  return i >= 0 ? Number(argv[i + 1]) : d;
};
const DRY = argv.includes('--dry-run');
const MINUTES = num('minutes', 60);
const INTERVAL = num('interval', 10);
const SEED = num('seed', 7);
const CONCURRENCY = 8;

export const FED = ['flight_status', 'flight_telemetry', 'passenger_itineraries', 'passenger_state'];
export const COLUMNS = tableColumns(readFileSync(join(ROOT, 'flink', 'seed', '01_sources.sql'), 'utf8'));

/** Current rows per fed table, from the simulator. */
export function snapshot(sim) {
  const t = sim.tables();
  const pick = (row, cols) => Object.fromEntries(cols.map(([c]) => [c, row[c] ?? null]));
  return {
    flight_status: t.flight_status,
    flight_telemetry: t.flight_telemetry,
    passenger_state: t.passenger_state,
    passenger_itineraries: t.passenger_state.map((p) => pick(p, COLUMNS.passenger_itineraries)),
  };
}

/** Rows that differ from what was sent; aircraft that left telemetry get a final LANDED row. */
export function diff(rowsByTable, sent, nowMs) {
  const changes = {};
  for (const table of FED) {
    const rows = rowsByTable[table] || [];
    const prev = sent[table] || new Map();
    const out = rows.filter((r) => prev.get(r.key) !== JSON.stringify(r));
    if (table === 'flight_telemetry') {
      const live = new Set(rows.map((r) => r.key));
      for (const [key, json] of prev) {
        if (!live.has(key) && JSON.parse(json).stage !== 'LANDED') out.push({ key, as_of: formatTs(nowMs), stage: 'LANDED', distance_to_go_nm: 0, ground_speed_kt: 0, altitude_ft: 0 });
      }
    }
    if (out.length) changes[table] = out;
  }
  return changes;
}

// ---------------------------------------------------------------- Avro binary encoding

function writeVarLong(out, n) {
  let v = BigInt.asUintN(64, (BigInt(n) << 1n) ^ (BigInt(n) >> 63n)); // zigzag
  while (v > 0x7fn) {
    out.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  out.push(Number(v));
}

/** 'YYYY-MM-DD HH:MM:SS[.ffffff]' (UTC wall time) -> microseconds since epoch, as BigInt. */
export function tsMicros(s) {
  const m = String(s).match(/^(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)(?:\.(\d{1,6}))?$/);
  if (!m) throw new Error(`bad timestamp ${s}`);
  const ms = Date.parse(`${m[1]}T${m[2]}Z`);
  return BigInt(ms) * 1000n + BigInt((m[3] || '').padEnd(6, '0'));
}

function encodeValue(out, schema, value) {
  if (Array.isArray(schema)) {
    const idx = value === null || value === undefined ? schema.findIndex((s) => s === 'null' || s.type === 'null') : schema.findIndex((s) => s !== 'null' && s.type !== 'null');
    if (idx < 0) throw new Error(`no union branch for ${value}`);
    writeVarLong(out, idx);
    return encodeValue(out, schema[idx], value);
  }
  const type = typeof schema === 'string' ? schema : schema.type;
  const logical = typeof schema === 'object' ? schema.logicalType : undefined;
  switch (type) {
    case 'null':
      return;
    case 'boolean':
      return out.push(value ? 1 : 0);
    case 'int':
      return writeVarLong(out, Math.round(Number(value)));
    case 'long': {
      if (/timestamp-micros$/.test(logical || '')) return writeVarLong(out, tsMicros(value));
      if (/timestamp-millis$/.test(logical || '')) return writeVarLong(out, tsMicros(value) / 1000n);
      return writeVarLong(out, Math.round(Number(value)));
    }
    case 'float':
    case 'double': {
      const b = Buffer.alloc(type === 'float' ? 4 : 8);
      type === 'float' ? b.writeFloatLE(Number(value)) : b.writeDoubleLE(Number(value));
      return out.push(...b);
    }
    case 'string': {
      const b = Buffer.from(String(value), 'utf8');
      writeVarLong(out, b.length);
      return out.push(...b);
    }
    case 'record':
      for (const f of schema.fields) encodeValue(out, f.type, value?.[f.name] ?? null);
      return;
    default:
      throw new Error(`unsupported Avro type ${JSON.stringify(schema)}`);
  }
}

/** Avro body of one record, without the Schema Registry header. */
export function avroEncode(schema, value) {
  const out = [];
  encodeValue(out, schema, value);
  return Buffer.from(out);
}

/** Confluent wire format: magic byte 0, 4-byte schema id, Avro body. */
export function wireEncode(schemaId, schema, value) {
  const header = Buffer.alloc(5);
  header.writeUInt8(0, 0);
  header.writeUInt32BE(schemaId, 1);
  return Buffer.concat([header, avroEncode(schema, value)]);
}

/** Latest value schema of a topic, via the Confluent CLI (no Schema Registry key needed). */
async function valueSchema(cli, env, topic) {
  let r;
  for (let attempt = 1; attempt <= 4; attempt++) {
    r = cli(['schema-registry', 'schema', 'describe', '--subject', `${topic}-value`, '--version', 'latest', '--environment', env.CONFLUENT_ENV_ID], { allowFail: true });
    if (r.status === 0) break;
    await sleep(5000 * attempt); // transient network errors (connection reset, no route to host)
  }
  if (r.status !== 0) throw new Error(`schema of ${topic}: ${r.out.slice(0, 300)}`);
  const id = Number(r.out.match(/Schema ID:\s*(\d+)/)?.[1]);
  const json = r.out.slice(r.out.indexOf('{'));
  if (!id) throw new Error(`no schema id for ${topic}: ${r.out.slice(0, 200)}`);
  return { id, schema: JSON.parse(json) };
}

// ---------------------------------------------------------------- Kafka REST produce

function producer(env) {
  const base = `${env.KAFKA_REST_ENDPOINT.replace(/\/+$/, '')}/kafka/v3/clusters/${env.CONFLUENT_CLUSTER_ID}/topics`;
  const auth = `Basic ${Buffer.from(`${env.KAFKA_API_KEY}:${env.KAFKA_API_SECRET}`).toString('base64')}`;
  return async (topic, key, valueBytes) => {
    for (let attempt = 1; ; attempt++) {
      let res;
      try {
        res = await fetch(`${base}/${topic}/records`, {
        method: 'POST',
        headers: { Authorization: auth, 'Content-Type': 'application/json' },
        signal: AbortSignal.timeout(20000),
        body: JSON.stringify({ key: { type: 'BINARY', data: Buffer.from(key, 'utf8').toString('base64') }, value: { type: 'BINARY', data: valueBytes.toString('base64') } }),
        });
      } catch (e) {
        if (attempt >= 3) throw new Error(`produce ${topic}/${key}: ${e.message}`);
        await sleep(1000 * attempt);
        continue;
      }
      const body = await res.json().catch(() => ({}));
      if (res.ok && (!body.error_code || body.error_code < 300)) return;
      if (attempt >= 3 || (res.status >= 400 && res.status < 429 && res.status !== 408)) throw new Error(`produce ${topic}/${key}: HTTP ${res.status} ${JSON.stringify(body).slice(0, 200)}`);
      await sleep(500 * attempt);
    }
  };
}

async function pool(items, n, fn) {
  let i = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => {
    while (i < items.length) await fn(items[i++]);
  }));
}

async function main() {
  const env = getEnv();
  const need = ['CONFLUENT_ENV_ID', 'CONFLUENT_CLUSTER_ID', 'KAFKA_REST_ENDPOINT', 'KAFKA_API_KEY', 'KAFKA_API_SECRET'].filter((k) => !env[k]);
  if (need.length && !DRY) throw new Error(`Missing in .env: ${need.join(', ')} (run scripts/seed.mjs first)`);
  const cli = makeCli({ secrets: [env.KAFKA_API_SECRET] });
  const schemas = {};
  if (!DRY) for (const t of FED) schemas[t] = await valueSchema(cli, env, t);
  const produce = DRY ? async () => {} : producer(env);
  const sim = new HubSim({ seed: SEED });
  const sent = Object.fromEntries(FED.map((t) => [t, new Map()]));
  const until = Date.now() + MINUTES * 60000;
  console.log(`Feeding ${FED.join(', ')} every ${INTERVAL}s for ${MINUTES} min via Kafka REST (seed ${SEED})`);
  let total = 0;

  for (let batch = 1; Date.now() < until; batch++) {
    const started = Date.now();
    sim.tick();
    const changes = diff(snapshot(sim), sent, sim.now());
    const jobs = Object.entries(changes).flatMap(([table, rows]) => rows.map((row) => ({ table, row })));
    try {
      await pool(jobs, CONCURRENCY, async ({ table, row }) => {
        if (!DRY) await produce(table, row.key, wireEncode(schemas[table].id, schemas[table].schema, row));
        sent[table].set(row.key, JSON.stringify(row));
      });
      total += jobs.length;
      if (batch === 1 || batch % 6 === 0 || DRY) {
        console.log(`[${new Date().toISOString().slice(11, 19)}] batch ${batch}: ${Object.entries(changes).map(([t, r]) => `${t} ${r.length}`).join(', ') || 'no changes'} · ${total} records so far`);
      }
    } catch (e) {
      console.error(`[${new Date().toISOString().slice(11, 19)}] batch ${batch} failed: ${cli.mask(e.message)}`);
      if (batch === 1) throw new Error('first batch failed; stopping');
    }
    if (DRY) break;
    await sleep(Math.max(500, INTERVAL * 1000 - (Date.now() - started)));
  }
  console.log(`Feed finished: ${total} records.`);
}

if (process.argv[1] && import.meta.url.endsWith(process.argv[1].split('/').pop())) {
  main().catch((e) => {
    console.error(`✗ ${e.message}`);
    process.exit(1);
  });
}
