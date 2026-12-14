import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { splitSql, fill } from '../scripts/deploy.mjs';
import { ROOT } from '../app/server/config.mjs';
import { HubSim } from '../app/shared/sim.mjs';
import { buildHubView, banksFromConnectionRows, formatTs, parseTs } from '../app/shared/hub.mjs';
import { LightningQueryApi } from '../app/server/lightning.mjs';
import { LiveSource } from '../app/server/live-source.mjs';

const sqlFiles = readdirSync(join(ROOT, 'flink')).filter((f) => f.endsWith('.sql')).sort();

test('every Flink SQL file splits into statements; hints survive, comments go', () => {
  const all = sqlFiles.flatMap((f) => splitSql(readFileSync(join(ROOT, 'flink', f), 'utf8')));
  assert.equal(all.length, 16);
  assert.ok(all.some((s) => s.includes("/*+ OPTIONS('scan.startup.mode' = 'latest-offset') */")));
  assert.ok(all.every((s) => !/^--/m.test(s)));
  const agent = all.find((s) => s.startsWith('CREATE AGENT'));
  assert.match(agent, /USING TOOLS hub_context/);
  assert.match(agent, /''SFO''/, 'quotes inside the prompt stay escaped');
  assert.ok(all.some((s) => /AI_RUN_AGENT\('hold_or_go_agent', r\.prompt, r\.request_id, 'agent_events'\)/.test(s)));
  assert.ok(all.some((s) => /TO_CHANGELOG\(/.test(s)));
});

test('splitSql respects semicolons inside strings', () => {
  assert.deepEqual(splitSql("SELECT 'a;b' AS x; -- c;\nSELECT 2"), ["SELECT 'a;b' AS x", 'SELECT 2']);
});

test('fill substitutes placeholders and escapes quotes', () => {
  assert.equal(fill("'${A}'", { A: "it's" }), "'it''s'");
  assert.throws(() => fill('${NOPE}', {}), /Unknown placeholder/);
});

test('timestamps round-trip in the Lightning format', () => {
  const ms = Date.parse('2026-12-10T12:37:00Z');
  assert.equal(formatTs(ms), '2026-12-10 12:37:00.000000');
  assert.equal(parseTs('2026-12-10 12:37:00.000000'), ms);
});

test('simulator: initial disruption puts arrivals in holding and the agent decides', async () => {
  const sim = new HubSim({ startMs: Date.parse('2026-12-10T10:40:00Z'), seed: 7 });
  const t0 = sim.tables();
  const holding = t0.flight_telemetry.filter((r) => r.stage === 'HOLDING').length;
  assert.ok(holding >= 2 && holding <= 3, `expected 2-3 arrivals in holding, got ${holding}`);
  sim.tick();
  await new Promise((r) => setTimeout(r, 4200));
  sim.tick();
  const t = sim.tables();
  assert.ok(t.hold_decisions.length > 0, 'agent produced decisions');
  const view = buildHubView({ ...t, passenger_state: t.passenger_state.filter((p) => p.risk === 'HIGH') }, { nowMs: sim.now() });
  assert.ok(view.candidates.length > 0);
  for (const c of view.candidates.filter((x) => x.decision)) assert.equal(c.guardrail.verdict, 'AGREES');
  const d = t.hold_decisions[0];
  const trace = sim.trace(d.request_id);
  assert.equal(trace[0].type, 'CHAT_MESSAGES');
  assert.equal(trace.at(-1).type, 'MODEL_RESPONSE');
  assert.ok(trace.some((e) => e.type === 'TOOL_CALL_REQUEST' && e.data.includes('connection_banks')));
});

test('simulator: approving a hold delays the outbound and protects its banks', async () => {
  const sim = new HubSim({ startMs: Date.parse('2026-12-10T10:40:00Z'), seed: 7 });
  sim.tick();
  await new Promise((r) => setTimeout(r, 4200));
  sim.tick();
  const hold = [...sim.decisions.values()].find((d) => d.decision === 'HOLD');
  assert.ok(hold, 'seed 7 produces at least one HOLD decision');
  const before = sim.flights.get(hold.outbound_flight_id).etd;
  assert.equal(sim.approve(hold.outbound_flight_id).ok, true);
  assert.ok(sim.flights.get(hold.outbound_flight_id).etd > before, 'approved hold pushes the ETD back');
});

test('connection_banks rows group by outbound flight', () => {
  const rows = [
    { key: 'RA689|RA417', outbound_flight_id: 'RA689', inbound_flight_id: 'RA417', pax: 7, connection_min: -15 },
    { key: 'RA689|RA184', outbound_flight_id: 'RA689', inbound_flight_id: 'RA184', pax: 15, connection_min: -50 },
    { key: 'RA687|RA417', outbound_flight_id: 'RA687', inbound_flight_id: 'RA417', pax: 9, connection_min: -25 },
  ];
  const g = banksFromConnectionRows(rows);
  assert.equal(g.get('RA689').banks.length, 2);
  assert.equal(g.get('RA687').banks[0].pax, 9);
});

test('live mode end to end against a fake Lightning Query API backed by the simulator', async () => {
  const sim = new HubSim({ startMs: Date.parse('2026-12-10T10:40:00Z'), seed: 11 });
  sim.tick();
  await new Promise((r) => setTimeout(r, 4200));
  sim.tick();
  const tables = sim.tables();
  // Pretend the Flink pipeline wrote connection_banks.
  tables.connection_banks = [];
  for (const p of tables.passenger_state.filter((x) => x.risk === 'HIGH')) {
    const key = `${p.connecting_flight_id}|${p.inbound_flight_id}`;
    let row = tables.connection_banks.find((r) => r.key === key);
    if (!row) {
      const out = tables.flight_status.find((f) => f.key === p.connecting_flight_id);
      row = { key, outbound_flight_id: p.connecting_flight_id, destination: out?.destination, outbound_std: out?.scheduled_departure, outbound_etd: out?.estimated_departure, outbound_status: out?.status, inbound_flight_id: p.inbound_flight_id, inbound_eta: p.inbound_estimated_arrival, pax: 0, connection_min: p.connection_minutes, hold_needed_min: 30 - p.connection_minutes };
      tables.connection_banks.push(row);
    }
    row.pax += 1;
  }
  const queries = [];
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const c of req) body += c;
    const { query } = JSON.parse(body);
    queries.push(query);
    const table = query.match(/FROM "([a-z_]+)"/)[1];
    let rows = tables[table];
    if (!rows) {
      res.writeHead(404, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ errors: [{ detail: `Table ${table} not found` }] }));
    }
    const keyEq = query.match(/"key" = '([^']+)'/);
    if (keyEq) rows = rows.filter((r) => r.key === keyEq[1]);
    const cols = Object.keys(rows[0] || { key: '' });
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ result: { schema: { columns: cols.map((name) => ({ name, type: { type: 'VARCHAR' } })) }, data: rows.map((r) => ({ row: cols.map((c) => (r[c] == null ? null : String(r[c]))) })) } }));
  });
  await new Promise((r) => server.listen(0, r));
  const { port } = server.address();
  try {
    const client = new LightningQueryApi({ endpoint: `http://127.0.0.1:${port}/query/v1`, environmentId: 'env-x', clusterId: 'lkc-x', apiKey: 'K', apiSecret: 'S' });
    const live = new LiveSource(client, { log: { error() {} } });
    await live.refresh();
    assert.equal(live.status.ok, true, JSON.stringify(live.status.errors));
    assert.equal(live.status.pipeline.connection_banks, true);
    assert.equal(live.status.pipeline.hold_decisions, true);
    const view = live.view({});
    assert.ok(view.candidates.length > 0, 'candidates built from connection_banks');
    assert.ok(view.candidates.some((c) => c.decision), 'decisions joined from hold_decisions');
    assert.equal(view.radar.filter((r) => r.stage === 'HOLDING').length, tables.flight_telemetry.filter((r) => r.stage === 'HOLDING').length);
    const pid = tables.passenger_state.find((p) => p.risk === 'HIGH').key;
    const pax = await live.passenger(pid);
    assert.equal(pax.passenger.key, pid);
    assert.ok(queries.every((q) => !/JOIN|GROUP BY|COUNT\(/i.test(q)), 'only Lightning-supported SQL is sent');
  } finally {
    server.close();
  }
});

test('teardown removes exactly what deploy creates and never the source topics', async () => {
  const { DROPS, PROTECTED, deployedStatementNames } = await import('../scripts/teardown.mjs');
  const { LIGHTNING } = await import('../scripts/deploy.mjs');
  assert.equal(deployedStatementNames().length, 16);
  assert.ok(deployedStatementNames().every((n) => n.startsWith('cg-')));
  const dropped = DROPS.map(([, n]) => n);
  for (const t of PROTECTED) {
    assert.ok(!dropped.includes(t), `${t} must not be dropped`);
    assert.ok(!(t in LIGHTNING), `${t} must not have Lightning turned off`);
  }
  const all = sqlFiles.flatMap((f) => splitSql(readFileSync(join(ROOT, 'flink', f), 'utf8')));
  const created = all.map((s) => s.match(/^CREATE\s+(TABLE|VIEW|AGENT|TOOL|CONNECTION|MODEL)\s+(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)/i)).filter(Boolean).map((m) => `${m[1].toUpperCase()} ${m[2]}`);
  assert.deepEqual([...created].sort(), DROPS.map(([k, n]) => `${k} ${n}`).sort(), 'every created object is dropped, nothing more');
});

test('feeder: column specs come from the seed DDL, only changes are resent, Avro wire format is exact', async () => {
  const { HubSim } = await import('../app/shared/sim.mjs');
  const { COLUMNS, FED, snapshot, diff, avroEncode, wireEncode, tsMicros } = await import('../scripts/feed.mjs');
  for (const t of FED) assert.ok(COLUMNS[t]?.length > 3, `${t} columns parsed`);
  const sim = new HubSim({ startMs: Date.parse('2026-12-10T10:40:00Z'), seed: 7 });
  const sent = Object.fromEntries(FED.map((t) => [t, new Map()]));
  const first = diff(snapshot(sim), sent, sim.now());
  assert.deepEqual(Object.keys(first).sort(), [...FED].sort());
  for (const [t, rows] of Object.entries(first)) for (const r of rows) sent[t].set(r.key, JSON.stringify(r));
  // Telemetry carries a real-time as_of, so it is resent each batch; the rest only on change.
  assert.deepEqual(Object.keys(diff(snapshot(sim), sent, sim.now())).filter((t) => t !== 'flight_telemetry'), [], 'unchanged tables are not resent');
  const gone = [...sent.flight_telemetry.entries()].find(([, j]) => JSON.parse(j).stage === 'CRUISING')[0];
  const landed = diff({ ...snapshot(sim), flight_telemetry: snapshot(sim).flight_telemetry.filter((r) => r.key !== gone) }, sent, sim.now());
  assert.equal(landed.flight_telemetry.find((r) => r.key === gone)?.stage, 'LANDED', 'aircraft leaving telemetry gets a LANDED row');

  // Same shape Flink registers: nullable unions, local-timestamp-micros.
  const schema = { type: 'record', name: 'r', fields: [
    { name: 'a', type: ['null', 'string'] },
    { name: 't', type: ['null', { type: 'long', logicalType: 'local-timestamp-micros' }] },
    { name: 'n', type: ['null', 'int'] },
    { name: 'd', type: ['null', 'double'] },
    { name: 'z', type: ['null', 'string'] },
  ] };
  const body = avroEncode(schema, { a: 'hi', t: '1970-01-01 00:00:00.000001', n: -1, d: 1.5, z: null });
  assert.deepEqual([...body], [2, 4, 104, 105, 2, 2, 2, 1, 2, 0, 0, 0, 0, 0, 0, 0xf8, 0x3f, 0]);
  assert.deepEqual([...wireEncode(100002, schema, {}).subarray(0, 5)], [0, 0, 1, 0x86, 0xa2]);
  assert.equal(tsMicros('2026-12-10 11:29:30.000000'), BigInt(Date.parse('2026-12-10T11:29:30Z')) * 1000n);
  // Every fed row encodes against a schema built from the DDL columns.
  for (const t of FED) {
    const s = { type: 'record', name: t, fields: COLUMNS[t].filter(([c]) => c !== 'key').map(([c, ty]) => ({ name: c, type: ['null', ty.startsWith('TIMESTAMP') ? { type: 'long', logicalType: 'local-timestamp-micros' } : ty.startsWith('INT') ? 'int' : ty.startsWith('DOUBLE') ? 'double' : 'string'] })) };
    for (const r of first[t]) assert.ok(avroEncode(s, r).length > 0);
  }
});

test('.env parsing: an empty value followed by a comment stays empty', async () => {
  const { loadDotEnv } = await import('../app/server/config.mjs');
  const { mkdtempSync, writeFileSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const f = join(mkdtempSync(join(tmpdir(), 'cg-env-')), '.env');
  writeFileSync(f, "A=       # optional comment\nB=value   # note\nC='quoted # kept'\nD=x#y\n");
  assert.deepEqual(loadDotEnv(f), { A: '', B: 'value', C: 'quoted # kept', D: 'x#y' });
});

test('CGK hub: Indonesian spokes, WIB passenger times, radar and decisions around Soekarno-Hatta', async () => {
  const { HubSim } = await import('../app/shared/sim.mjs');
  const { buildHubView, HUBS, AIRPORTS } = await import('../app/shared/hub.mjs');
  const { LAND } = await import('../app/shared/maps.mjs');
  const sim = new HubSim({ hub: 'CGK', seed: 42, startMs: Date.parse('2026-12-10T13:20:00Z') });
  sim.tick();
  const t = sim.tables();
  const spokes = new Set(Object.keys(HUBS.CGK.spokes));
  for (const f of t.flight_status) {
    assert.ok((f.origin === 'CGK' && spokes.has(f.destination)) || (f.destination === 'CGK' && spokes.has(f.origin)), `${f.key} ${f.origin}->${f.destination}`);
  }
  for (const code of spokes) assert.ok(AIRPORTS[code], `${code} has coordinates`);
  assert.deepEqual(t.hotel_inventory.map((h) => h.key), HUBS.CGK.hotels.map((h) => h.name));
  const view = buildHubView({ ...t, passenger_state: t.passenger_state.filter((p) => p.risk === 'HIGH') }, { nowMs: sim.now(), hub: 'CGK' });
  assert.ok(view.radar.length > 5, 'aircraft around CGK');
  assert.ok(view.radar.some((r) => r.stage === 'HOLDING' && r.inbound), 'the opening thunderstorm puts CGK arrivals in holding');
  assert.ok(view.radar.every((r) => r.distanceFromHubNm < 2200), 'radar distances are measured from CGK');
  assert.ok(view.candidates.length > 0, 'at-risk connection banks at CGK');
  const msg = t.hold_decisions.map((d) => d.passenger_message_reaccommodated).find((m) => / at \d\d:\d\d /.test(m || ''));
  if (msg) assert.match(msg, / at \d\d:\d\d WIB/, 'passengers get local (WIB) times');
  assert.ok(LAND.CGK.length >= 10 && LAND.CGK.every((ring) => ring.length >= 4), 'coastlines for the radar');
});

test('hub defaults: the simulator runs CGK, live mode stays on the SFO pipeline, HUB wins', async () => {
  const { loadConfig } = await import('../app/server/config.mjs');
  const creds = { CONFLUENT_GLOBAL_API_KEY: 'k', CONFLUENT_GLOBAL_API_SECRET: 's', CONFLUENT_ENV_ID: 'env-1', CONFLUENT_CLUSTER_ID: 'lkc-1' };
  assert.equal(loadConfig({}).hub, 'CGK');
  assert.equal(loadConfig({ MODE: 'sim', ...creds }).hub, 'CGK');
  assert.equal(loadConfig(creds).hub, 'SFO');
  assert.equal(loadConfig({ HUB: 'sfo' }).hub, 'SFO');
  assert.equal(loadConfig({ HUB: 'CGK', ...creds }).hub, 'CGK');
});

test('static build (Vercel): dashboard and shared modules, marked to run the simulator in the browser', async () => {
  const { spawnSync } = await import('node:child_process');
  const { mkdtempSync, existsSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const out = mkdtempSync(join(tmpdir(), 'cg-static-'));
  const r = spawnSync(process.execPath, [join(ROOT, 'scripts', 'build-static.mjs')], { env: { ...process.env, OUT_DIR: out, HUB: '' }, encoding: 'utf8' });
  assert.equal(r.status, 0, r.stderr);
  const html = readFileSync(join(out, 'index.html'), 'utf8');
  assert.match(html, /<meta name="cg-static-hub" content="CGK" \/>/);
  assert.match(html, /<title>Connection Guardian · CGK Hold-or-Go<\/title>/);
  for (const f of ['app.js', 'local-api.js', 'styles.css', 'shared/sim-source.mjs', 'shared/sim.mjs', 'shared/hub.mjs', 'shared/policy.mjs', 'shared/maps.mjs']) {
    assert.ok(existsSync(join(out, f)), `${f} in the build`);
  }
  // Everything the browser loads resolves inside the build: absolute imports point at shipped files.
  for (const f of ['app.js', 'local-api.js']) {
    for (const [, spec] of readFileSync(join(out, f), 'utf8').matchAll(/(?:from|import\()\s*'(\/[^']+)'/g)) {
      assert.ok(existsSync(join(out, spec)), `${f} imports ${spec}`);
    }
  }
  const bad = spawnSync(process.execPath, [join(ROOT, 'scripts', 'build-static.mjs')], { env: { ...process.env, OUT_DIR: out, HUB: 'XXX' }, encoding: 'utf8' });
  assert.notEqual(bad.status, 0);
});

test('the browser API answers like the server in simulation mode', async () => {
  // local-api.js imports /shared/sim-source.mjs by URL; load the same SimSource from disk and drive
  // the module through a data: URL with that import rewritten.
  const { pathToFileURL } = await import('node:url');
  const src = readFileSync(join(ROOT, 'app', 'public', 'local-api.js'), 'utf8').replace(
    "'/shared/sim-source.mjs'",
    `'${pathToFileURL(join(ROOT, 'app', 'shared', 'sim-source.mjs')).href}'`,
  );
  const { createLocalApi } = await import(`data:text/javascript,${encodeURIComponent(src)}`);
  globalThis.location ??= { origin: 'http://static.test' };
  const api = createLocalApi('CGK');
  try {
    const s = await (await api('/api/state')).json();
    assert.equal(s.mode, 'sim');
    assert.equal(s.hub, 'CGK');
    assert.equal(s.transport, 'browser');
    assert.ok(Array.isArray(s.candidates) && Array.isArray(s.radar) && s.kpis);
    const held = await (await api('/api/sim/disrupt', { method: 'POST' })).json();
    assert.ok(Array.isArray(held.held));
    const samples = (await (await api('/api/passenger')).json()).samples;
    assert.ok(samples.length > 0);
    const p = await (await api(`/api/passenger?id=${encodeURIComponent(samples[0])}`)).json();
    assert.equal(p.passenger?.key, samples[0]);
    assert.equal((await api('/api/action', { method: 'POST', body: '{}' })).status, 400);
    assert.equal((await api('/api/nope')).status, 404);

    // What-if: per request, never stored; unknown keys dropped.
    const wi = encodeURIComponent(JSON.stringify({ holdCostPerMinute: 90, bogus: 1 }));
    const w = await (await api(`/api/state?whatif=${wi}`)).json();
    assert.deepEqual(w.whatIf, { holdCostPerMinute: 90 });
    assert.equal(w.policy.holdCostPerMinute, 90);
    assert.equal(w.defaultPolicy.holdCostPerMinute, 170);
    assert.equal((await (await api('/api/state')).json()).whatIf, null);

    // Decision log: an approval is recorded with both verdicts and the controller's what-if.
    assert.deepEqual((await (await api('/api/audit')).json()).entries, []);
    const flight = s.candidates[0].outboundFlightId;
    await api('/api/action', { method: 'POST', body: JSON.stringify({ flight, action: 'OVERRIDE', note: 'gate conflict', whatIf: { churnCost: 200 } }) });
    const [entry] = (await (await api('/api/audit')).json()).entries;
    assert.equal(entry.outbound_flight_id, flight);
    assert.equal(entry.action, 'OVERRIDE');
    assert.equal(entry.note, 'gate conflict');
    assert.equal(entry.what_if, '{"churnCost":200}');
    assert.ok(['HOLD', 'DEPART_ON_TIME'].includes(entry.model_decision));
  } finally {
    api.stop();
  }
});

test('activeStartMs keeps the clock inside a connection bank, so the demo always has traffic', async () => {
  const { activeStartMs } = await import('../app/shared/sim.mjs');
  const H = 3_600_000;
  // CGK bank: 22:00 UTC (05:00 WIB) for 16 h. Mid-bank keeps real time; after the bank jumps ahead.
  const mid = Date.parse('2026-12-10T05:00:00Z');
  assert.equal(activeStartMs('CGK', mid), mid);
  const late = Date.parse('2026-12-10T15:30:00Z'); // 22:30 WIB, bank over
  assert.equal(activeStartMs('CGK', late), Date.parse('2026-12-10T22:00:00Z') + 3 * H);
  const { HUBS } = await import('../app/shared/hub.mjs');
  for (const hub of Object.keys(HUBS)) {
    for (let h = 0; h < 24; h += 1) {
      const now = Date.parse('2026-12-10T00:00:00Z') + h * H;
      const sim = new HubSim({ hub, seed: 42, startMs: activeStartMs(hub, now) });
      const t = sim.tables();
      assert.ok(t.passenger_state.some((p) => p.risk === 'HIGH'), `${hub} at ${h}:00 UTC has passengers at risk`);
    }
  }
});

test('airport switcher: every hub is complete, and the server runs a simulator per ?hub=', async () => {
  const { HUBS, AIRPORTS } = await import('../app/shared/hub.mjs');
  assert.deepEqual(Object.keys(HUBS), ['CGK', 'DPS', 'UPG', 'KNO', 'SFO'], 'switcher order: Indonesian hubs first');
  for (const h of Object.values(HUBS)) {
    assert.ok(h.city && h.tz?.label && h.radar?.maxNm && h.weather, `${h.code} profile`);
    assert.ok(AIRPORTS[h.code], `${h.code} has coordinates`);
    for (const [code, min] of Object.entries(h.spokes)) {
      assert.ok(AIRPORTS[code], `${h.code} spoke ${code} has coordinates`);
      assert.ok(min >= 30 && min <= 400, `${h.code}-${code} block time ${min} min`);
    }
    assert.equal(h.hotels.length, 3, `${h.code} hotels`);
  }

  const { spawn } = await import('node:child_process');
  const port = 18000 + Math.floor(Math.random() * 2000);
  const child = spawn(process.execPath, [join(ROOT, 'app', 'server', 'index.mjs')], { env: { ...process.env, MODE: 'sim', HUB: '', PORT: String(port) }, stdio: ['ignore', 'pipe', 'pipe'] });
  try {
    await new Promise((resolve, reject) => {
      child.stdout.on('data', (d) => /localhost/.test(String(d)) && resolve());
      child.on('exit', (code) => reject(new Error(`server exited ${code}`)));
    });
    const state = async (q = '') => (await fetch(`http://127.0.0.1:${port}/api/state${q}`)).json();
    assert.equal((await state()).hub, 'CGK', 'default hub');
    assert.equal((await state('?hub=dps')).hub, 'DPS', 'switcher hub, case-insensitive');
    assert.equal((await state('?hub=XXX')).hub, 'CGK', 'unknown hub falls back to the default');
    const kno = await state('?hub=KNO');
    assert.equal(kno.hub, 'KNO');
    assert.ok(kno.hotels.some((x) => x.name === HUBS.KNO.hotels[0].name), 'KNO hotels');
    // Actions stay with their hub.
    const flight = kno.candidates[0].outboundFlightId;
    const r = await fetch(`http://127.0.0.1:${port}/api/action?hub=KNO`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ flight, action: 'APPROVE' }) });
    assert.equal(r.status, 200);
    assert.equal((await state('?hub=KNO')).candidates.find((c) => c.outboundFlightId === flight)?.action?.action, 'APPROVE');
    assert.ok(!(await state()).candidates.some((c) => c.action), 'CGK has no KNO approvals');
    // Scenarios and bulk approval go to the hub named too; bulk approval re-checks every flight.
    const post = (path, body) => fetch(`http://127.0.0.1:${port}${path}`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    const sc = await post('/api/sim/scenario?hub=KNO', { name: 'groundstop' });
    assert.equal(sc.status, 200);
    assert.equal((await sc.json()).scenario, 'groundstop');
    assert.equal((await post('/api/sim/scenario?hub=KNO', { name: 'nope' })).status, 400);
    const bulk = await (await post('/api/action/bulk?hub=KNO', { flights: [flight] })).json();
    assert.deepEqual(bulk.approved, []);
    assert.deepEqual(bulk.skipped, [{ flight, reason: 'already decided' }]);
    assert.ok('impact' in kno && 'totals' in kno.impact, 'state carries the impact summary');
  } finally {
    child.kill();
  }
});
