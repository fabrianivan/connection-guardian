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
  const sim = new HubSim({ startMs: Date.now(), seed: 11 });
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
