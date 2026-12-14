// Live data source: reads the SFO hub's Lightning Tables in Confluent Cloud.
//
// Upstream tables (already Lightning-enabled in the airline dataset):
//   flight_status, flight_telemetry, passenger_state, hotel_inventory
// Tables produced by this project's Flink pipeline (enable Lightning on them with scripts/deploy.mjs):
//   connection_banks, hold_decisions, passenger_outcomes, hub_kpis, agent_events
//
// Lightning Tables serve single-table lookups, filters and range scans; all joins and
// aggregations happen upstream in Flink, or in buildHubView for the fallback path.

import { buildHubView, formatTs } from '../shared/hub.mjs';
import { ImpactLedger } from '../shared/impact.mjs';
import { id, lit } from './lightning.mjs';

const H = 3600_000;
const AIRBORNE = ['CLIMBING', 'CRUISING', 'DESCENDING', 'HOLDING', 'APPROACH', 'TAKEOFF', 'EN_ROUTE', 'ENROUTE', 'FINAL'];

export class LiveSource {
  constructor(client, { refreshMs = 3000, hub = 'SFO', log = console } = {}) {
    this.client = client;
    this.refreshMs = refreshMs;
    this.hub = hub;
    this.log = log;
    this.tables = {};
    this.status = { ok: false, lastRefresh: null, errors: {}, pipeline: {}, latencyMs: null, queries: 0 };
    this.activity = [];
    this.ledger = new ImpactLedger();
    this.seenRequests = new Set();
    this.timer = null;
  }

  mode() {
    return 'live';
  }

  start() {
    const loop = async () => {
      try {
        await this.refresh();
      } catch (e) {
        this.log.error?.('refresh failed', e);
      }
      this.timer = setTimeout(loop, this.refreshMs);
    };
    loop();
  }

  stop() {
    clearTimeout(this.timer);
  }

  async #q(table, sql, opts) {
    try {
      const r = await this.client.query(table, sql, opts);
      delete this.status.errors[table];
      this.status.queries += 1;
      this.latencies = [...(this.latencies || []).slice(-49), r.latencyMs];
      return r.rows;
    } catch (e) {
      this.status.errors[table] = e.message;
      if (e.missingTable) this.status.pipeline[table] = false;
      throw e;
    }
  }

  async #optional(table, sql, opts) {
    try {
      const rows = await this.#q(table, sql, opts);
      this.status.pipeline[table] = true;
      return rows;
    } catch {
      return null;
    }
  }

  async refresh() {
    const now = Date.now();
    const ts = (ms) => lit(formatTs(ms).slice(0, 19));
    const maxRows = this.client.maxRows;
    const hub = lit(this.hub);

    const [telemetry, inbound, outbound, hotels, banks, decisions] = await Promise.allSettled([
      this.#q('flight_telemetry', `SELECT * FROM ${id('flight_telemetry')} WHERE ${id('stage')} IN (${AIRBORNE.map(lit).join(', ')})`, { maxRows }),
      this.#q('flight_status', `SELECT * FROM ${id('flight_status')} WHERE ${id('destination')} = ${hub} AND ${id('scheduled_arrival')} BETWEEN ${ts(now - 4 * H)} AND ${ts(now + 8 * H)}`, { maxRows }),
      this.#q('flight_status', `SELECT * FROM ${id('flight_status')} WHERE ${id('origin')} = ${hub} AND ${id('scheduled_departure')} BETWEEN ${ts(now - 2 * H)} AND ${ts(now + 20 * H)} ORDER BY ${id('scheduled_departure')} ASC`, { maxRows }),
      this.#q('hotel_inventory', `SELECT * FROM ${id('hotel_inventory')}`, { maxRows: 50 }),
      this.#optional('connection_banks', `SELECT * FROM ${id('connection_banks')}`, { maxRows }),
      this.#optional('hold_decisions', `SELECT * FROM ${id('hold_decisions')}`, { maxRows }),
    ]);

    const t = { ...this.tables };
    if (telemetry.status === 'fulfilled') t.flight_telemetry = telemetry.value;
    if (inbound.status === 'fulfilled' && outbound.status === 'fulfilled') t.flight_status = dedupe([...inbound.value, ...outbound.value]);
    if (hotels.status === 'fulfilled') t.hotel_inventory = hotels.value;
    t.connection_banks = banks.status === 'fulfilled' ? banks.value : null;
    t.hold_decisions = decisions.status === 'fulfilled' ? decisions.value : null;

    // Without Flink's connection_banks, aggregate HIGH-risk passengers here.
    if (!t.connection_banks || !t.connection_banks.length) {
      t.passenger_state = await this.#atRiskPassengers(now, t.flight_status || []);
    }

    this.tables = t;
    this.#trackDecisions(t.hold_decisions || []);
    const failed = [telemetry, inbound, outbound, hotels].filter((r) => r.status === 'rejected');
    this.status.ok = failed.length === 0;
    this.status.lastRefresh = new Date().toISOString();
    this.status.latencyMs = median(this.latencies || []);
  }

  async #atRiskPassengers(now, flights) {
    const since = lit(formatTs(now - 1 * H).slice(0, 19));
    const base = `SELECT * FROM ${id('passenger_state')} WHERE ${id('risk')} = 'HIGH' AND ${id('inbound_estimated_arrival')} >= ${since}`;
    try {
      const rows = await this.#q('passenger_state', base, { maxRows: this.client.maxRows });
      if (rows.length < this.client.maxRows) return rows;
    } catch {
      return this.tables.passenger_state || [];
    }
    // Result hit the transport's row cap (RTCE MCP: 200). Page by delayed inbound flight instead.
    const delayed = flights
      .filter((f) => f.destination === this.hub && f.estimated_arrival && f.estimated_arrival > f.scheduled_arrival)
      .map((f) => f.key);
    const out = [];
    for (const inboundId of delayed) {
      try {
        out.push(...(await this.#q('passenger_state', `${base} AND ${id('inbound_flight_id')} = ${lit(inboundId)}`, { maxRows: this.client.maxRows })));
      } catch {}
    }
    return out;
  }

  #trackDecisions(rows) {
    const firstLoad = !this.primed;
    this.primed = true;
    for (const d of rows) {
      if (!d.request_id || this.seenRequests.has(d.request_id)) continue;
      this.seenRequests.add(d.request_id);
      if (firstLoad) continue; // don't replay history as new activity
      const flight = String(d.outbound_flight_id || d.key).split('-')[0];
      this.activity.unshift({
        ts: new Date().toISOString(),
        kind: 'decision',
        text: `${flight}: ${d.decision === 'HOLD' ? `HOLD ${d.hold_minutes} min, ${d.pax_protected} pax protected` : `DEPART ON TIME, ${d.pax_to_reaccommodate ?? 0} pax rebooked proactively`}`,
      });
    }
    this.activity.length = Math.min(this.activity.length, 40);
  }

  view(actions, policyOverrides = null) {
    const passenger_state = (this.tables.passenger_state || []).filter((p) => String(p.risk).toUpperCase() === 'HIGH');
    const nowMs = Date.now();
    const view = buildHubView({ ...this.tables, passenger_state }, { nowMs, actions, hub: this.hub, policyOverrides });
    this.ledger.observe(view.candidates, nowMs);
    return { ...view, impact: this.ledger.summary(nowMs) };
  }

  async passenger(passengerId) {
    const key = lit(passengerId);
    const rows = await this.#q('passenger_state', `SELECT * FROM ${id('passenger_state')} WHERE ${id('key')} = ${key}`, { maxRows: 1 });
    const p = rows[0] || null;
    const outcome = (await this.#optional('passenger_outcomes', `SELECT * FROM ${id('passenger_outcomes')} WHERE ${id('key')} = ${key}`, { maxRows: 1 }))?.[0] || null;
    let decision = null;
    if (p?.connecting_flight_id) {
      decision = (await this.#optional('hold_decisions', `SELECT * FROM ${id('hold_decisions')} WHERE ${id('key')} = ${lit(p.connecting_flight_id)}`, { maxRows: 1 }))?.[0] || null;
    }
    return { passenger: p, outcome, decision };
  }

  async samplePassengers(n = 6) {
    const rows = (this.tables.passenger_state || []).filter((p) => p.risk === 'HIGH');
    return rows.slice(0, n).map((p) => p.key);
  }

  async trace(requestId) {
    return (
      (await this.#optional('agent_events', `SELECT * FROM ${id('agent_events')} WHERE ${id('request_id')} = ${lit(requestId)} ORDER BY ${id('iteration')} ASC`, { maxRows: 100 })) || []
    );
  }
}

function dedupe(rows) {
  const m = new Map();
  for (const r of rows) m.set(r.key, r);
  return [...m.values()];
}

function median(xs) {
  if (!xs.length) return null;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)];
}
