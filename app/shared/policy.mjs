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
});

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
 */
export function evaluateHold({ banks = [], outboundStatus = 'ON_TIME', alternativeWaitMin = null, hotels = [] }, policy = POLICY) {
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

  // Candidate holds: 0, or exactly what one bank needs (anything in between protects nobody extra).
  const holds = [0, ...new Set(needsHold.map((b) => b.holdNeededMin).filter((h) => h <= maxHold))].sort((a, b) => a - b);
  const options = holds.map((h) => {
    const paxProtected = needsHold.filter((b) => b.holdNeededMin <= h).reduce((s, b) => s + b.pax, 0);
    const holdCost = h * policy.holdCostPerMinute;
    const avoided = paxProtected * cost.perPax;
    return { holdMinutes: h, paxProtected, holdCost, avoided, net: avoided - holdCost };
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
