// Hold-or-Go decision policy.
//
// This is the same policy the Flink Streaming Agent is given in its prompt
// (flink/03_streaming_agent.sql). The app uses it as a deterministic baseline:
// every agent decision is checked against it, and disagreements are flagged
// for a human controller instead of being applied silently.
//
// Pure ES module: runs in Node and in the browser.

export const POLICY = Object.freeze({
  hub: 'SFO',
  // Gate-to-gate minimum connection with a connection-assist escort.
  minConnectMinutes: 30,
  // Upstream risk flag: connections shorter than this are HIGH risk.
  riskThresholdMinutes: 45,
  // Hold caps. The longer cap applies only when missing the flight means an overnight stay.
  maxHoldMinutes: 30,
  maxHoldOvernightMinutes: 45,
  // Cost of holding a departure, per minute: aircraft + crew + gate + onboard passengers' delay.
  holdCostPerMinute: 170,
  // Cost of one misconnected passenger.
  misconnectHandlingCost: 150, // rebooking, agent time, goodwill credit
  mealVoucherPer3h: 15,
  overnightAfterMinutes: 360, // a wait longer than 6 h needs a hotel
  churnCost: 120, // expected future revenue lost per misconnected customer
  hotelFallbackRate: 399, // distressed rate when every partner hotel is sold out
  // Partial holds: with a fast-track escort, passengers can still make a connection up to
  // sprintMinutes shorter than the minimum, but only some of them do.
  sprintMinutes: 8,
  sprintSuccessRate: 0.5,
  // Downstream knock-on: the held aircraft's next rotation. Minutes beyond the turnaround
  // buffer delay the next departure too; a hold past the crew's duty slack needs a crew swap.
  turnBufferMinutes: 20,
  knockOnCostPerMinute: 90,
  crewSlackMinutes: 40,
  crewSwapCost: 2500,
});

/**
 * The what-if overrides that actually change the policy: known numeric keys, non-negative
 * numbers, rates at most 1. Moving the hold cap moves the overnight cap with it (unless that is
 * given too), so an overnight flight never gets a shorter cap than any other.
 */
export function cleanOverrides(overrides = {}, policy = POLICY) {
  const out = {};
  for (const [k, v] of Object.entries(overrides || {})) {
    if (v === null || v === '' || typeof v === 'boolean') continue;
    let n = Number(v);
    if (!(k in policy) || typeof policy[k] !== 'number' || !Number.isFinite(n) || n < 0) continue;
    if (k.endsWith('Rate')) n = Math.min(1, n);
    if (n !== policy[k]) out[k] = n;
  }
  if ('maxHoldMinutes' in out && !('maxHoldOvernightMinutes' in out)) {
    const shifted = out.maxHoldMinutes + (policy.maxHoldOvernightMinutes - policy.maxHoldMinutes);
    if (shifted !== policy.maxHoldOvernightMinutes) out.maxHoldOvernightMinutes = shifted;
  }
  return out;
}

/** The policy with what-if overrides applied (see cleanOverrides). */
export function withOverrides(overrides = {}, policy = POLICY) {
  return Object.freeze({ ...policy, ...cleanOverrides(overrides, policy) });
}

/**
 * Cost of holding a departure h minutes: the direct per-minute cost plus the knock-on on the
 * aircraft's next rotation and a crew swap when the hold eats the crew's duty slack.
 */
export function holdCost(h, { turnBufferMin, crewSlackMin } = {}, policy = POLICY) {
  const buffer = turnBufferMin ?? policy.turnBufferMinutes;
  const slack = crewSlackMin ?? policy.crewSlackMinutes;
  const direct = h * policy.holdCostPerMinute;
  const knockOn = Math.max(0, h - buffer) * policy.knockOnCostPerMinute;
  const crew = h > 0 && h > slack ? policy.crewSwapCost : 0;
  return { total: direct + knockOn + crew, direct, knockOn, crew };
}

/** Minutes of hold needed so a bank of passengers can make the connection. */
export function holdNeeded(connectionMinutes, policy = POLICY) {
  return policy.minConnectMinutes - connectionMinutes;
}

/** Cheapest partner hotel that still has rooms, or a fallback when all are sold out. */
export function cheapestHotel(hotels = [], roomsNeeded = 1, policy = POLICY) {
  const open = hotels
    .filter((h) => Number(h.available) >= roomsNeeded)
    .sort((a, b) => Number(a.rate) - Number(b.rate));
  if (open.length) return { name: open[0].name, rate: Number(open[0].rate), soldOut: false };
  const partial = hotels
    .filter((h) => Number(h.available) > 0)
    .sort((a, b) => Number(a.rate) - Number(b.rate));
  if (partial.length) return { name: partial[0].name, rate: Number(partial[0].rate), soldOut: false, partial: true };
  return { name: null, rate: policy.hotelFallbackRate, soldOut: true };
}

/**
 * Cost of one passenger missing the connection.
 * @param {number|null} waitMinutes minutes until the next departure to the same destination (null: none known)
 * @param {number} hotelRate nightly rate of the hotel they would get
 */
export function misconnectCost(waitMinutes, hotelRate, policy = POLICY) {
  const wait = waitMinutes == null ? 24 * 60 : Math.max(0, waitMinutes);
  const meals = policy.mealVoucherPer3h * Math.max(1, Math.ceil(wait / 180));
  const overnight = wait > policy.overnightAfterMinutes;
  const hotel = overnight ? hotelRate : 0;
  return {
    perPax: policy.misconnectHandlingCost + meals + hotel + policy.churnCost,
    overnight,
    breakdown: { handling: policy.misconnectHandlingCost, meals, hotel, churn: policy.churnCost },
  };
}

/**
 * Baseline Hold-or-Go evaluation for one outbound flight.
 *
 * @param {object} input
 * @param {Array<{inboundFlightId:string, pax:number, connectionMin:number}>} input.banks
 *        connecting passengers at risk, grouped by inbound flight
 * @param {string} input.outboundStatus  flight_status.status of the outbound flight
 * @param {number|null} input.alternativeWaitMin minutes from outbound STD to next departure to same destination
 * @param {Array<{name:string, available:number, rate:number}>} input.hotels
 * @param {number} [input.turnBufferMin] slack before the aircraft's next departure (default: policy)
 * @param {number} [input.crewSlackMin] crew duty slack (default: policy)
 */
export function evaluateHold({ banks = [], outboundStatus = 'ON_TIME', alternativeWaitMin = null, hotels = [], turnBufferMin, crewSlackMin }, policy = POLICY) {
  const enriched = banks.map((b) => ({ ...b, holdNeededMin: holdNeeded(b.connectionMin, policy) }));
  const paxAtRisk = enriched.reduce((s, b) => s + b.pax, 0);
  const assisted = enriched.filter((b) => b.holdNeededMin <= 0);
  const paxAssisted = assisted.reduce((s, b) => s + b.pax, 0);
  const needsHold = enriched.filter((b) => b.holdNeededMin > 0);
  const paxNeedingHold = paxAtRisk - paxAssisted;

  const hotel = cheapestHotel(hotels, Math.max(1, paxNeedingHold), policy);
  const cost = misconnectCost(alternativeWaitMin, hotel.rate, policy);
  const maxHold = cost.overnight ? policy.maxHoldOvernightMinutes : policy.maxHoldMinutes;

  const departed = ['DEPARTED', 'LANDED', 'CANCELLED', 'IN_AIR'].includes(String(outboundStatus).toUpperCase());

  // Candidate holds: 0, exactly what one bank needs, or that minus the fast-track sprint
  // (a partial hold: only sprintSuccessRate of that bank makes it). Anything in between protects nobody extra.
  // The sprint comes with a hold only: departing on time protects no one beyond the escort.
  const sprint = policy.sprintMinutes;
  const candidates = needsHold.flatMap((b) => [b.holdNeededMin, b.holdNeededMin - sprint]).filter((h) => h > 0 && h <= maxHold);
  const holds = [0, ...new Set(candidates)].sort((a, b) => a - b);
  const ctx = { turnBufferMin, crewSlackMin };
  const options = holds.map((h) => {
    const full = needsHold.filter((b) => b.holdNeededMin <= h).reduce((s, b) => s + b.pax, 0);
    const sprinting = sprint > 0 && h > 0 ? needsHold.filter((b) => b.holdNeededMin > h && b.holdNeededMin - sprint <= h).reduce((s, b) => s + b.pax, 0) : 0;
    const paxProtected = full + Math.floor(sprinting * policy.sprintSuccessRate);
    const hc = holdCost(h, ctx, policy);
    const avoided = paxProtected * cost.perPax;
    return { holdMinutes: h, paxProtected, paxSprinting: sprinting, partial: sprinting > 0, holdCost: hc.total, holdCostBreakdown: hc, avoided, net: avoided - hc.total };
  });

  let best = options[0];
  if (!departed) {
    for (const o of options) if (o.net > best.net) best = o;
  }
  const hold = !departed && best.holdMinutes > 0 && best.net > 0;
  const chosen = hold ? best : options[0];
  const paxToReaccommodate = paxNeedingHold - chosen.paxProtected;

  return {
    decision: hold ? 'HOLD' : 'DEPART_ON_TIME',
    holdMinutes: chosen.holdMinutes,
    paxAtRisk,
    paxAssisted,
    paxProtected: chosen.paxProtected,
    paxToReaccommodate,
    misconnectCostPerPax: cost.perPax,
    costBreakdown: cost.breakdown,
    overnight: cost.overnight,
    maxHoldMinutes: maxHold,
    holdCost: chosen.holdCost,
    holdCostBreakdown: chosen.holdCostBreakdown,
    partialHold: hold && chosen.partial,
    paxSprinting: hold ? chosen.paxSprinting : 0,
    misconnectCostAvoided: chosen.avoided,
    netBenefit: chosen.net,
    hotel: cost.overnight ? hotel : null,
    hotelRoomsToBlock: cost.overnight ? paxToReaccommodate : 0,
    banks: enriched,
    options,
    departed,
  };
}

/**
 * What one at-risk passenger is told, given the decision for their outbound flight. Mirrors
 * flink/04_passenger_outcomes.sql. FAST_TRACK: the hold is up to sprintMinutes short of what
 * the passenger needs, so an agent rushes them to the gate and a seat on the next flight is
 * kept for them in case they miss it.
 * @param {number} holdNeededMin minutes of hold this passenger needs
 * @param {{decision:string, hold_minutes?:number, holdMinutes?:number}|null} decision
 */
export function passengerOutcome(holdNeededMin, decision, policy = POLICY) {
  if (holdNeededMin <= 0) return 'PROTECTED_WITH_ASSIST';
  if (!decision) return 'PENDING';
  const hold = Number(decision.hold_minutes ?? decision.holdMinutes ?? 0);
  if (String(decision.decision).toUpperCase() === 'HOLD' && hold > 0) {
    if (holdNeededMin <= hold) return 'PROTECTED_BY_HOLD';
    if (policy.sprintMinutes > 0 && holdNeededMin - policy.sprintMinutes <= hold) return 'FAST_TRACK';
  }
  return 'REACCOMMODATE';
}

/**
 * Compare an agent decision with the baseline. Agreement lets a controller approve in
 * one click; disagreement is shown as "needs review" with the reasons.
 */
export function guardrail(agent, baseline, { holdToleranceMin = 5 } = {}) {
  if (!agent) return { verdict: 'PENDING', reasons: ['Waiting for the Streaming Agent'] };
  const reasons = [];
  const agentDecision = String(agent.decision || '').toUpperCase();
  if (!['HOLD', 'DEPART_ON_TIME'].includes(agentDecision)) reasons.push(`Unrecognised decision "${agent.decision}"`);
  if (agentDecision && agentDecision !== baseline.decision) {
    reasons.push(`Agent says ${agentDecision}, cost model says ${baseline.decision}`);
  }
  if (agentDecision === 'HOLD') {
    const h = Number(agent.holdMinutes ?? agent.hold_minutes);
    if (!Number.isFinite(h)) reasons.push('Hold length missing');
    else {
      if (h > baseline.maxHoldMinutes) reasons.push(`Hold ${h} min exceeds the ${baseline.maxHoldMinutes} min policy cap`);
      if (baseline.decision === 'HOLD' && Math.abs(h - baseline.holdMinutes) > holdToleranceMin) {
        reasons.push(`Hold ${h} min vs ${baseline.holdMinutes} min in the cost model`);
      }
    }
    if (baseline.departed) reasons.push('Flight has already departed');
  }
  return { verdict: reasons.length ? 'REVIEW' : 'AGREES', reasons };
}
