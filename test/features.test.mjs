// Disruption scenarios, the impact tracker, bulk approval and decision deadlines.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { ROOT } from '../app/server/config.mjs';
import { HubSim, SCENARIOS } from '../app/shared/sim.mjs';
import { buildHubView, approvalBlocker, formatTs, DECISION_LEAD_MIN } from '../app/shared/hub.mjs';
import { impactEntry, ImpactLedger } from '../app/shared/impact.mjs';

const MIN = 60_000;
const T = (hhmm) => Date.parse(`2026-12-10T${hhmm}:00Z`);

const candidate = (over = {}) => ({
  outboundFlightId: 'RA601-20261210',
  etd: new Date(T('06:00')).toISOString(),
  turnBufferMin: 20,
  // Minimum connection 30 min: the first bank needs a 20 min hold, the second makes it with an escort.
  banks: [{ pax: 10, connectionMin: 10 }, { pax: 5, connectionMin: 35 }],
  decision: { agentStatus: 'SUCCESS', decision: 'HOLD', holdMinutes: 20, paxProtected: 10, netBenefit: 1000, misconnectCostPerPax: 300 },
  action: null,
  ...over,
});

test('impact: the agent plan against never holding and always holding, in the default policy', () => {
  const e = impactEntry(candidate());
  assert.equal(e.atRisk, 15);
  assert.deepEqual(e.plan, { pax: 15, net: 1000 });
  assert.deepEqual(e.never, { pax: 5, net: 0 });
  // Always hold waits the full 20 min for everyone: 10 pax x $300 minus 20 min x $170.
  assert.deepEqual(e.always, { pax: 15, net: 10 * 300 - 20 * 170, holdMinutes: 20 });
  assert.equal(e.status, 'OPEN');

  const over = impactEntry(candidate({ action: { action: 'OVERRIDE' } }));
  assert.deepEqual(over.plan, { pax: 5, net: 0 }, 'an overridden plan counts as no hold');
  assert.equal(over.status, 'OVERRIDDEN');
  assert.equal(impactEntry(candidate({ decision: null })), null, 'nothing until the agent decides');
  assert.equal(impactEntry(candidate({ etd: null, std: null })), null);
});

test('impact ledger: keeps departed flights, drops ones that stop being at risk, sums over the day', () => {
  const ledger = new ImpactLedger();
  const late = candidate({ outboundFlightId: 'RA602-20261210', etd: new Date(T('07:00')).toISOString() });
  ledger.observe([candidate(), late], T('05:00'));
  assert.equal(ledger.summary(T('05:00')).flights, 2);
  // RA602 leaves the queue two hours before departure: its passengers are fine now.
  ledger.observe([candidate()], T('05:10'));
  assert.deepEqual([...ledger.entries.keys()], ['RA601-20261210']);
  // RA601 leaves the queue as it departs: it stays in the day's totals.
  ledger.observe([], T('06:02'));
  const s = ledger.summary(T('06:02'));
  assert.equal(s.flights, 1);
  assert.equal(s.departed, 1);
  assert.equal(s.totals.plan.net, 1000);
  assert.equal(s.totals.always.net, -400);
  assert.deepEqual(s.series, [{ t: T('06:00'), id: 'RA601-20261210', plan: 1000, always: -400 }]);
});

test('deadlines and bulk approval rules on the hub view', () => {
  const nowMs = T('05:00');
  // Three different destinations, so no flight is another's cheap alternative.
  const flight = (key, std, destination, extra = {}) => ({
    key, origin: 'CGK', destination, scheduled_departure: formatTs(std), scheduled_arrival: formatTs(std + 110 * MIN),
    estimated_departure: formatTs(std), estimated_arrival: formatTs(std + 110 * MIN), status: 'ON_TIME', ...extra,
  });
  const pax = (out, n, conn) => Array.from({ length: n }, (_, i) => ({
    key: `P-${out}-${i}`, inbound_flight_id: 'RA101-20261210', connecting_flight_id: out, final_destination: '?',
    connection_minutes: conn, risk: 'HIGH', inbound_estimated_arrival: formatTs(nowMs + 20 * MIN),
  }));
  const decision = (out, d, hold, n) => ({
    key: out, outbound_flight_id: out, request_id: `${out}-1`, agent_status: 'SUCCESS', decision: d, hold_minutes: hold,
    pax_at_risk: n, pax_protected: d === 'HOLD' ? n : 0, pax_to_reaccommodate: 0, net_benefit_usd: 100, misconnect_cost_per_pax_usd: 789,
  });
  const t = {
    flight_status: [flight('RA601-20261210', T('05:40'), 'DPS', { gate_change_min: 12 }), flight('RA602-20261210', T('05:50'), 'SUB'), flight('RA603-20261210', T('06:00'), 'KNO')],
    passenger_state: [...pax('RA601-20261210', 8, 20), ...pax('RA602-20261210', 6, 32), ...pax('RA603-20261210', 4, 32)],
    hotel_inventory: [],
    hold_decisions: [decision('RA601-20261210', 'HOLD', 10, 8), decision('RA602-20261210', 'DEPART_ON_TIME', 0, 6), decision('RA603-20261210', 'DEPART_ON_TIME', 0, 4)],
  };
  const actions = { 'RA603-20261210': { action: 'APPROVE' } };
  const v = buildHubView(t, { nowMs, hub: 'CGK', actions });
  const by = Object.fromEntries(v.candidates.map((c) => [c.outboundFlightId.slice(0, 5), c]));

  // A hold waits on the controller until DECISION_LEAD_MIN before departure.
  assert.equal(by.RA601.needsAction, true);
  assert.equal(by.RA601.minutesToDeadline, 40 - DECISION_LEAD_MIN);
  assert.equal(by.RA601.gateChangeMin, 12);
  // Departing on time with an escort needs nobody; an approved card waits on nobody either.
  assert.equal(by.RA602.needsAction, false);
  assert.equal(by.RA603.needsAction, false);

  assert.equal(approvalBlocker(by.RA601), null, 'hold that matches the cost model');
  assert.equal(approvalBlocker(by.RA602), null);
  assert.equal(approvalBlocker(by.RA603), 'already decided');
  assert.equal(approvalBlocker(undefined), 'no longer at risk');
  assert.equal(approvalBlocker({ ...by.RA601, decision: null }), 'agent still deciding');
  assert.equal(approvalBlocker({ ...by.RA601, decisionStale: true }), 'agent re-assessing');
  assert.equal(approvalBlocker({ ...by.RA601, guardrail: { verdict: 'REVIEW' } }), 'needs review');
});

test('scenarios: storm, ground stop and gate change each make the hub harder in their own way', () => {
  assert.deepEqual(Object.keys(SCENARIOS), ['atc', 'storm', 'groundstop', 'gatechange']);
  const sim = new HubSim({ hub: 'CGK', seed: 42, startMs: T('05:00'), initialDisruption: false });
  const highRisk = (out) => sim.tables().passenger_state.filter((p) => p.risk === 'HIGH' && (!out || p.connecting_flight_id === out)).length;

  const eta = (id) => Date.parse(`${sim.tables().flight_status.find((f) => f.key === id).estimated_arrival.slice(0, 19)}Z`);
  const etaBefore = Object.fromEntries([...sim.flights.keys()].map((id) => [id, sim.flights.get(id).eta]));
  const storm = sim.scenario('storm');
  assert.ok(storm.flights.length >= 3 && storm.flights.length <= 5, `storm holds ${storm.flights.length}`);
  // Each arrival holds 35-85 min once it reaches the holding fix, so it lands at least that much later.
  for (const id of storm.flights) assert.ok(eta(id) - etaBefore[id] >= 10 * MIN, `${id} lands later`);
  assert.ok(storm.flights.every((id) => sim.flights.get(id).holdUntil - sim.flights.get(id).holdFrom >= 35 * MIN));

  const before = Object.fromEntries(sim.tables().flight_status.map((f) => [f.key, f]));
  const stop = sim.scenario('groundstop');
  assert.ok(stop.flights.length > 0);
  const after = Object.fromEntries(sim.tables().flight_status.map((f) => [f.key, f]));
  for (const id of stop.flights) {
    const moved = (Date.parse(`${after[id].estimated_departure.slice(0, 19)}Z`) - Date.parse(`${before[id].estimated_departure.slice(0, 19)}Z`)) / MIN;
    assert.ok(moved >= 30 && moved <= 60, `${id} held ${moved} min at origin`);
    assert.ok(Date.parse(`${before[id].estimated_departure.slice(0, 19)}Z`) > sim.now(), `${id} had not left yet`);
  }

  const risk0 = highRisk();
  const gate = sim.scenario('gatechange');
  assert.ok(gate.flights.length >= 1 && gate.flights.length <= 2);
  for (const id of gate.flights) assert.equal(sim.tables().flight_status.find((f) => f.key === id).gate_change_min, 12);
  assert.ok(highRisk() > risk0, 'a far pier puts more connections at risk');

  assert.equal(sim.scenario('nope'), null);
  assert.equal(sim.scenario('__proto__'), null);
});

test('browser API: scenarios, bulk approval of agreed decisions, impact totals', async () => {
  const src = readFileSync(join(ROOT, 'app', 'public', 'local-api.js'), 'utf8').replace(
    "'/shared/sim-source.mjs'",
    `'${pathToFileURL(join(ROOT, 'app', 'shared', 'sim-source.mjs')).href}'`,
  );
  const { createLocalApi } = await import(`data:text/javascript,${encodeURIComponent(src)}`);
  globalThis.location ??= { origin: 'http://static.test' };
  const api = createLocalApi('CGK');
  const post = (path, body) => api(path, { method: 'POST', body: JSON.stringify(body) });
  try {
    const sc = await (await post('/api/sim/scenario', { name: 'gatechange' })).json();
    assert.equal(sc.scenario, 'gatechange');
    assert.ok(Array.isArray(sc.flights));
    assert.equal((await post('/api/sim/scenario', { name: 'bogus' })).status, 400);

    // Give the simulated agent time to decide (1.5-4 s per flight).
    await new Promise((r) => setTimeout(r, 4600));
    const s = await (await api('/api/state')).json();
    const decided = s.candidates.filter((c) => c.decision);
    assert.ok(decided.length > 0);
    assert.equal(s.impact.flights, decided.length, 'the ledger has every decided flight');
    assert.ok(s.candidates.every((c) => 'minutesToDeadline' in c && 'needsAction' in c));

    const agreed = s.candidates.filter((c) => !approvalBlocker(c)).map((c) => c.outboundFlightId);
    const others = s.candidates.filter((c) => approvalBlocker(c)).map((c) => c.outboundFlightId);
    const r = await (await post('/api/action/bulk', { flights: [...agreed, ...others, agreed[0]] })).json();
    assert.deepEqual(r.approved.sort(), [...agreed].sort());
    assert.deepEqual(r.skipped.map((x) => x.flight).sort(), [...others].sort());

    const audit = (await (await api('/api/audit')).json()).entries;
    assert.equal(audit.length, agreed.length);
    assert.ok(audit.every((e) => e.action === 'APPROVE' && e.note === 'bulk approval' && e.guardrail === 'AGREES'));
    const again = await (await post('/api/action/bulk', { flights: agreed })).json();
    assert.deepEqual(again.approved, []);
    assert.ok(again.skipped.every((x) => x.reason === 'already decided'));
    const s2 = await (await api('/api/state')).json();
    assert.equal(s2.impact.approved, agreed.length);
  } finally {
    api.stop();
  }
});
