// Simulation data source: same interface as LiveSource, backed by the in-process HubSim.

import { HubSim } from '../shared/sim.mjs';
import { buildHubView } from '../shared/hub.mjs';

export class SimSource {
  constructor({ speed = 1, seed = 42, hub = 'SFO' } = {}) {
    this.sim = new HubSim({ speed, seed, hub });
    this.hub = this.sim.hub;
    this.status = { ok: true, lastRefresh: null, errors: {}, pipeline: { connection_banks: true, hold_decisions: true, agent_events: true }, latencyMs: 0, queries: 0 };
    this.timer = null;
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

  view(actions) {
    const t = this.sim.tables();
    const passenger_state = t.passenger_state.filter((p) => p.risk === 'HIGH');
    return buildHubView({ ...t, passenger_state }, { nowMs: this.sim.now(), actions, hub: this.hub });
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

  setSpeed(speed) {
    this.sim.setSpeed(speed);
  }

  applyAction(outboundId, action, note) {
    return action === 'APPROVE' ? this.sim.approve(outboundId) : this.sim.override(outboundId, note);
  }
}
