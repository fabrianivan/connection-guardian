// Impact tracker: what the agent's decisions are worth over the day, against two simple
// strategies a hub could run without it: never hold (rebook everyone who misses) and always hold
// (wait for the last connecting passenger, however long). Net values are in dollars against never
// hold, the same baseline as each card's "net benefit".
//
// Every number uses the default policy, the one the agent decides with, so a controller's what-if
// never rewrites the day's results. Pure ES module: runs in Node and in the browser.

import { POLICY, holdCost, holdNeeded } from './policy.mjs';

const MIN = 60_000;

/**
 * One decided outbound flight under the three strategies, or null while the agent has not decided.
 * A flight the controller overrode counts as no hold: the agent's plan was not applied.
 * @param {object} c a candidate from buildHubView
 */
export function impactEntry(c, policy = POLICY) {
  const d = c?.decision;
  if (!d || String(d.agentStatus || 'SUCCESS').toUpperCase() !== 'SUCCESS') return null;
  const t = Date.parse(c.etd || c.std || '');
  if (!Number.isFinite(t)) return null;
  const banks = (c.banks || []).map((b) => ({ pax: Number(b.pax) || 0, need: holdNeeded(Number(b.connectionMin) || 0, policy) }));
  const atRisk = banks.reduce((s, b) => s + b.pax, 0);
  const assisted = banks.filter((b) => b.need <= 0).reduce((s, b) => s + b.pax, 0);
  const perPax = d.misconnectCostPerPax ?? c.baseline?.misconnectCostPerPax ?? 0;
  const longest = Math.max(0, ...banks.map((b) => b.need));
  const always = longest > 0
    ? { pax: atRisk, net: (atRisk - assisted) * perPax - holdCost(longest, { turnBufferMin: c.turnBufferMin }, policy).total, holdMinutes: longest }
    : { pax: atRisk, net: 0, holdMinutes: 0 };
  const overridden = c.action?.action === 'OVERRIDE';
  return {
    id: c.outboundFlightId,
    t,
    atRisk,
    status: overridden ? 'OVERRIDDEN' : c.action?.action === 'APPROVE' ? 'APPROVED' : 'OPEN',
    plan: overridden ? { pax: assisted, net: 0 } : { pax: (Number(d.paxProtected) || 0) + assisted, net: Number(d.netBenefit) || 0 },
    never: { pax: assisted, net: 0 },
    always,
  };
}

/**
 * Keeps the latest impact entry of every outbound flight the agent decided, also after it leaves
 * the queue. Feed it each view's candidates; a flight that leaves the queue more than a few minutes
 * before its departure is no longer at risk and is dropped, one that leaves around departure stays.
 */
export class ImpactLedger {
  constructor({ keepMs = 24 * 60 * MIN, departGraceMs = 5 * MIN } = {}) {
    this.entries = new Map();
    this.keepMs = keepMs;
    this.departGraceMs = departGraceMs;
  }

  observe(candidates = [], nowMs = Date.now()) {
    const seen = new Set();
    for (const c of candidates) {
      seen.add(c.outboundFlightId);
      const e = impactEntry(c);
      if (e) this.entries.set(e.id, e);
    }
    for (const [id, e] of this.entries) {
      if (e.t < nowMs - this.keepMs) this.entries.delete(id);
      else if (!seen.has(id) && e.t > nowMs + this.departGraceMs) this.entries.delete(id);
    }
  }

  /** Totals per strategy and the cumulative net over departure time (flights still to go included). */
  summary(nowMs = Date.now()) {
    const list = [...this.entries.values()].sort((a, b) => a.t - b.t || a.id.localeCompare(b.id));
    const total = (k) => ({ pax: list.reduce((s, e) => s + e[k].pax, 0), net: list.reduce((s, e) => s + e[k].net, 0) });
    let plan = 0;
    let always = 0;
    const series = list.map((e) => ({ t: e.t, id: e.id, plan: (plan += e.plan.net), always: (always += e.always.net) }));
    const count = (s) => list.filter((e) => e.status === s).length;
    return {
      now: nowMs,
      flights: list.length,
      departed: list.filter((e) => e.t <= nowMs).length,
      approved: count('APPROVED'),
      overridden: count('OVERRIDDEN'),
      paxAtRisk: list.reduce((s, e) => s + e.atRisk, 0),
      totals: { plan: total('plan'), never: total('never'), always: total('always') },
      series,
    };
  }
}
