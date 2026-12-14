// Simulation data source: same interface as LiveSource, backed by HubSim. Runs in Node (app/server)
// and in the browser (the static build that Vercel serves).

import { HubSim, activeStartMs, SCENARIOS } from './sim.mjs';
import { buildHubView, actionRecord, parseWhatIf, approvalBlocker } from './hub.mjs';
import { ImpactLedger } from './impact.mjs';

// Re-exported for the browser API (app/public/local-api.js).
export { actionRecord, parseWhatIf, approvalBlocker, SCENARIOS };

export class SimSource {
  constructor({ speed = 1, seed = 42, hub = 'SFO', startMs = activeStartMs(hub) } = {}) {
    this.sim = new HubSim({ startMs, speed, seed, hub });
    this.hub = this.sim.hub;
    this.status = { ok: true, lastRefresh: null, errors: {}, pipeline: { connection_banks: true, hold_decisions: true, agent_events: true }, latencyMs: 0, queries: 0 };
    this.timer = null;
    this.ledger = new ImpactLedger();
  }

  mode() {
    return 'sim';
  }

  get activity() {
    return this.sim.activity;
  }

  start() {
    this.sim.tick();
    this.timer = setInterval(() => {
      this.sim.tick();
      this.status.lastRefresh = new Date().toISOString();
    }, 1000);
  }

  stop() {
    clearInterval(this.timer);
  }

  now() {
    return this.sim.now();
  }

  view(actions, policyOverrides = null) {
    const t = this.sim.tables();
    const nowMs = this.sim.now();
    const passenger_state = t.passenger_state.filter((p) => p.risk === 'HIGH');
    const view = buildHubView({ ...t, passenger_state }, { nowMs, actions, hub: this.hub, policyOverrides });
    // The ledger reads the agent's decisions and the default policy only, so any view can feed it.
    this.ledger.observe(view.candidates, nowMs);
    return { ...view, impact: this.ledger.summary(nowMs) };
  }

  async passenger(passengerId) {
    const p = this.sim.passenger(passengerId);
    const decision = p ? this.sim.decisions.get(p.connecting_flight_id) || null : null;
    return { passenger: p, outcome: null, decision };
  }

  async samplePassengers(n = 6) {
    return this.sim.samplePassengers(n);
  }

  async trace(requestId) {
    return this.sim.trace(requestId);
  }

  disrupt() {
    return this.sim.injectDisruption({ count: 3, minHold: 30, maxHold: 70 });
  }

  /** Start a disruption scenario by name (see SCENARIOS); null for an unknown name. */
  scenario(name) {
    return this.sim.scenario(name);
  }

  setSpeed(speed) {
    this.sim.setSpeed(speed);
  }

  applyAction(outboundId, action, note) {
    return action === 'APPROVE' ? this.sim.approve(outboundId) : this.sim.override(outboundId, note);
  }
}
