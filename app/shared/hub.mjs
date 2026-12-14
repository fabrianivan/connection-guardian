// Turns rows from the hub's Lightning Tables into the dashboard's view model.
// The same code runs on rows from Confluent Cloud (live mode) and from the simulator.
// Pure ES module: runs in Node and in the browser.

import { POLICY, evaluateHold, guardrail, holdNeeded, withOverrides, cleanOverrides, passengerOutcome } from './policy.mjs';
import { LAND } from './maps.mjs';

export const AIRPORTS = Object.freeze({
  SFO: [37.6188, -122.375],
  ORD: [41.9742, -87.9073],
  SEA: [47.4502, -122.3088],
  LAX: [33.9416, -118.4085],
  DEN: [39.8561, -104.6737],
  PHX: [33.4373, -112.0078],
  DFW: [32.8998, -97.0403],
  ATL: [33.6407, -84.4277],
  JFK: [40.6413, -73.7781],
  BOS: [42.3656, -71.0096],
  MSP: [44.8848, -93.2223],
  LAS: [36.084, -115.1537],
  SAN: [32.7338, -117.1933],
  PDX: [45.5898, -122.5951],
  SLC: [40.7899, -111.9791],
  IAH: [29.9902, -95.3368],
  // Indonesia
  CGK: [-6.1256, 106.6559],
  DPS: [-8.7482, 115.1675],
  SUB: [-7.3798, 112.7869],
  KNO: [3.6422, 98.8853],
  UPG: [-5.0617, 119.554],
  BPN: [-1.2683, 116.8945],
  YIA: [-7.9007, 110.0573],
  PLM: [-2.8983, 104.6997],
  PKU: [0.4608, 101.4445],
  BTH: [1.121, 104.119],
  PNK: [-0.1507, 109.4039],
  BDJ: [-3.4424, 114.7626],
  MDC: [1.5493, 124.9259],
  LOP: [-8.7573, 116.2767],
  PDG: [-0.7869, 100.2809],
  DJJ: [-2.577, 140.5163],
  LBJ: [-8.4866, 119.8891],
  TMC: [-9.4097, 119.244],
  KOE: [-10.1716, 123.671],
  AMQ: [-3.7103, 128.0889],
  TIM: [-4.5283, 136.8873],
  KDI: [-4.0816, 122.4182],
  PLW: [-0.9185, 119.9097],
  GTO: [0.6371, 122.8495],
  TTE: [0.8314, 127.3814],
  SOQ: [-0.8941, 131.2872],
  BTJ: [5.5229, 95.4206],
  TNJ: [0.9226, 104.5322],
  DJB: [-1.638, 103.644],
  BKS: [-3.8637, 102.339],
  FLZ: [2.2597, 98.9919],
  GNS: [1.1663, 97.7047],
});

/**
 * Hub profiles: the airports the simulator flies, their block times (minutes), the partner
 * hotels, the local clock the dashboard shows, and when the day's connection bank starts.
 * Pick one with HUB=<code>, or with the dashboard's airport switcher in simulation. The simulator
 * and the hosted demo default to CGK, live mode to SFO, because the pipeline in flink/ and the agent
 * prompt are written for the SFO dataset.
 */
export const HUBS = Object.freeze({
  CGK: {
    code: 'CGK',
    name: 'Soekarno-Hatta International, Jakarta',
    city: 'Jakarta',
    tz: { label: 'WIB', offsetMin: 7 * 60 },
    bankStartUtcMin: -2 * 60, // 22:00 UTC the day before = 05:00 WIB
    spokes: { DPS: 110, SUB: 85, KNO: 140, UPG: 140, BPN: 120, YIA: 75, PLM: 60, PKU: 100, BTH: 100, PNK: 85, BDJ: 100, MDC: 200, LOP: 115, PDG: 105, DJJ: 315 },
    hotels: [
      { name: 'FM7 Resort Hotel Jakarta', rooms: 120, rate: 68 },
      { name: 'Swiss-Belinn Airport Jakarta', rooms: 90, rate: 55 },
      { name: 'Orchardz Hotel Bandara', rooms: 0, rate: 49 },
    ],
    weather: 'Thunderstorms over the Java Sea',
    // A larger k keeps the map close to true distances, so the islands stay recognisable.
    // fit: crop the scope to the land and airports instead of the full circle.
    radar: { maxNm: 1250, k: 300, rings: [150, 500, 1000], fit: true },
    land: LAND.CGK,
  },
  // More Indonesian hubs for the switcher. Block times follow the CGK schedule's minutes per nm;
  // the CGK coastlines cover the whole archipelago, so every Indonesian hub reuses them.
  DPS: {
    code: 'DPS',
    name: 'I Gusti Ngurah Rai International, Bali',
    city: 'Bali',
    tz: { label: 'WITA', offsetMin: 8 * 60 },
    bankStartUtcMin: -3 * 60, // 21:00 UTC the day before = 05:00 WITA
    spokes: { CGK: 105, SUB: 55, YIA: 75, LOP: 45, LBJ: 70, TMC: 65, KOE: 105, UPG: 80, BPN: 95, BDJ: 80, MDC: 150, AMQ: 150, TIM: 215, DJJ: 250, KNO: 205 },
    hotels: [
      { name: 'Novotel Bali Ngurah Rai Airport', rooms: 85, rate: 72 },
      { name: 'ibis Bali Kuta', rooms: 60, rate: 41 },
      { name: 'Aston Kuta Hotel & Residence', rooms: 0, rate: 58 },
    ],
    weather: 'Thunderstorms over the Lombok Strait',
    radar: { maxNm: 1250, k: 300, rings: [150, 500, 1000], fit: true },
    land: LAND.CGK,
  },
  UPG: {
    code: 'UPG',
    name: 'Sultan Hasanuddin International, Makassar',
    city: 'Makassar',
    tz: { label: 'WITA', offsetMin: 8 * 60 },
    bankStartUtcMin: -3 * 60, // 05:00 WITA
    spokes: { CGK: 140, SUB: 95, DPS: 80, BPN: 70, PLW: 70, KDI: 60, GTO: 90, MDC: 105, TTE: 115, AMQ: 105, SOQ: 135, TIM: 175, DJJ: 210, KOE: 90, LBJ: 60 },
    hotels: [
      { name: 'Swiss-Belhotel Makassar', rooms: 95, rate: 52 },
      { name: 'Aston Makassar Hotel', rooms: 70, rate: 47 },
      { name: 'Four Points by Sheraton Makassar', rooms: 0, rate: 61 },
    ],
    weather: 'Squall line over the Makassar Strait',
    radar: { maxNm: 1250, k: 300, rings: [150, 500, 1000], fit: true },
    land: LAND.CGK,
  },
  KNO: {
    code: 'KNO',
    name: 'Kualanamu International, Medan',
    city: 'Medan',
    tz: { label: 'WIB', offsetMin: 7 * 60 },
    bankStartUtcMin: -2 * 60, // 05:00 WIB
    spokes: { CGK: 135, BTJ: 65, PDG: 70, PKU: 65, BTH: 80, TNJ: 85, DJB: 95, PLM: 105, BKS: 100, FLZ: 45, GNS: 55, SUB: 180, YIA: 165, DPS: 205, PNK: 125 },
    hotels: [
      { name: 'Aryaduta Medan', rooms: 110, rate: 45 },
      { name: 'JW Marriott Hotel Medan', rooms: 80, rate: 78 },
      { name: 'Hotel Santika Premiere Dyandra Medan', rooms: 0, rate: 52 },
    ],
    weather: 'Thunderstorms over North Sumatra',
    radar: { maxNm: 1250, k: 300, rings: [150, 500, 1000], fit: true },
    land: LAND.CGK,
  },
  SFO: {
    code: 'SFO',
    name: 'San Francisco International',
    city: 'San Francisco',
    tz: { label: 'UTC', offsetMin: 0 },
    bankStartUtcMin: -5 * 60, // 19:00 UTC the day before
    spokes: { ORD: 235, SEA: 102, LAX: 64, DEN: 135, PHX: 100, DFW: 192, ATL: 268, JFK: 319, BOS: 332, MSP: 206, LAS: 72, SAN: 76, PDX: 88, SLC: 94, IAH: 211 },
    hotels: [
      { name: 'SFO Airport Marriott Waterfront', rooms: 149, rate: 229 },
      { name: 'Hilton SFO Airport Bayfront', rooms: 109, rate: 249 },
      { name: 'Grand Hyatt at SFO', rooms: 0, rate: 329 },
    ],
    weather: 'Thunderstorms over the Sierra',
    // Approach radar: log scale out to maxNm; a small k spreads the airspace near the hub.
    radar: { maxNm: 2600, k: 40, rings: [100, 500, 1000, 2000] },
    land: [],
  },
});

/** Profile of a hub code (case-insensitive); unknown codes fall back to SFO. */
export function hubProfile(code) {
  return HUBS[String(code || 'SFO').toUpperCase()] || HUBS.SFO;
}

const R_NM = 3440.065;
const rad = (d) => (d * Math.PI) / 180;
const deg = (r) => (r * 180) / Math.PI;

export function distanceNm([lat1, lon1], [lat2, lon2]) {
  const dLat = rad(lat2 - lat1);
  const dLon = rad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 + Math.cos(rad(lat1)) * Math.cos(rad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * R_NM * Math.asin(Math.min(1, Math.sqrt(a)));
}

export function bearingDeg([lat1, lon1], [lat2, lon2]) {
  const y = Math.sin(rad(lon2 - lon1)) * Math.cos(rad(lat2));
  const x = Math.cos(rad(lat1)) * Math.sin(rad(lat2)) - Math.sin(rad(lat1)) * Math.cos(rad(lat2)) * Math.cos(rad(lon2 - lon1));
  return (deg(Math.atan2(y, x)) + 360) % 360;
}

/** Point at a distance (nm) and bearing (deg) from a start point. */
export function destinationPoint([lat, lon], bearing, distNm) {
  const d = distNm / R_NM;
  const b = rad(bearing);
  const lat1 = rad(lat);
  const lon1 = rad(lon);
  const lat2 = Math.asin(Math.sin(lat1) * Math.cos(d) + Math.cos(lat1) * Math.sin(d) * Math.cos(b));
  const lon2 = lon1 + Math.atan2(Math.sin(b) * Math.sin(d) * Math.cos(lat1), Math.cos(d) - Math.sin(lat1) * Math.sin(lat2));
  return [deg(lat2), ((deg(lon2) + 540) % 360) - 180];
}

// Lightning Tables return TIMESTAMP values as "YYYY-MM-DD HH:MM:SS.ffffff" (UTC in this dataset).
export function parseTs(v) {
  if (v == null || v === '') return null;
  if (typeof v === 'number') return v;
  const s = String(v).trim().replace(' ', 'T');
  const iso = /[zZ]|[+-]\d\d:?\d\d$/.test(s) ? s : `${s.slice(0, 23)}Z`;
  const t = Date.parse(iso);
  return Number.isNaN(t) ? null : t;
}

export function formatTs(ms) {
  const d = new Date(ms);
  const p = (n, w = 2) => String(n).padStart(w, '0');
  return `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}.000000`;
}

const num = (v, d = null) => {
  if (v == null || v === '') return d;
  const n = Number(v);
  return Number.isFinite(n) ? n : d;
};

/**
 * Minutes before departure by which a controller has to act on a decision: after that the doors
 * close and a hold can no longer be arranged. Each candidate carries its countdown to this point.
 */
export const DECISION_LEAD_MIN = 10;

const GROUND_STAGES = new Set(['LANDED', 'AT_GATE', 'PARKED', 'ARRIVED', 'SCHEDULED', 'CANCELLED']);
const GONE = new Set(['DEPARTED', 'LANDED', 'CANCELLED', 'ARRIVED', 'IN_AIR']);

/** Group HIGH-risk passenger_state rows into connection banks per outbound flight. */
export function banksFromPassengers(passengers) {
  const byOutbound = new Map();
  for (const p of passengers) {
    if (String(p.risk).toUpperCase() !== 'HIGH' || !p.connecting_flight_id) continue;
    const out = p.connecting_flight_id;
    if (!byOutbound.has(out)) byOutbound.set(out, new Map());
    const banks = byOutbound.get(out);
    const k = p.inbound_flight_id;
    const conn = num(p.connection_minutes, 0);
    const b = banks.get(k) || { inboundFlightId: k, pax: 0, connectionMin: conn, inboundEta: p.inbound_estimated_arrival, finalDestination: p.final_destination };
    b.pax += 1;
    b.connectionMin = Math.min(b.connectionMin, conn);
    banks.set(k, b);
  }
  return byOutbound;
}

/** Group connection_banks rows (written by Flink, one row per inbound->outbound bank) by outbound flight. */
export function banksFromConnectionRows(rows) {
  const byOutbound = new Map();
  for (const r of rows) {
    const out = r.outbound_flight_id || String(r.key).split('|')[0];
    if (!byOutbound.has(out)) byOutbound.set(out, { info: r, banks: [] });
    byOutbound.get(out).banks.push({
      inboundFlightId: r.inbound_flight_id,
      pax: num(r.pax, 0),
      connectionMin: num(r.connection_min, 0),
      inboundEta: r.inbound_eta,
      origin: r.inbound_origin,
    });
  }
  return byOutbound;
}

/** Next departure from the hub to `destination` after `afterMs`. */
export function nextDeparture(flightRows, destination, afterMs, excludeKey, hub = POLICY.hub) {
  let best = null;
  for (const f of flightRows) {
    if (f.origin !== hub || f.destination !== destination || f.key === excludeKey) continue;
    if (String(f.status).toUpperCase() === 'CANCELLED') continue;
    const std = parseTs(f.scheduled_departure);
    if (std == null || std <= afterMs) continue;
    if (!best || std < best.std) best = { flightId: f.key, std };
  }
  return best;
}

function agentDecisionFromRow(r) {
  if (!r) return null;
  return {
    requestId: r.request_id,
    agentStatus: r.agent_status,
    decision: r.decision,
    holdMinutes: num(r.hold_minutes, 0),
    paxProtected: num(r.pax_protected, 0),
    paxToReaccommodate: num(r.pax_to_reaccommodate, 0),
    misconnectCostPerPax: num(r.misconnect_cost_per_pax_usd),
    holdCost: num(r.hold_cost_usd),
    misconnectCostAvoided: num(r.misconnect_cost_avoided_usd),
    netBenefit: num(r.net_benefit_usd),
    alternativeFlightId: r.alternative_flight_id || null,
    hotelName: r.hotel_name || null,
    hotelRoomsToBlock: num(r.hotel_rooms_to_block, 0),
    confidence: num(r.confidence),
    rationale: r.rationale || '',
    messageProtected: r.passenger_message_protected || '',
    messageReaccommodated: r.passenger_message_reaccommodated || '',
    paxAtRiskSeen: num(r.pax_at_risk),
    triggerInboundFlightId: r.trigger_inbound_flight_id || null,
    decidedAt: r.decided_at || null,
    latencyMs: num(r.latency_ms),
    simulated: Boolean(r.simulated),
  };
}

/**
 * Build the dashboard view.
 * @param {object} t rows by table name: flight_status, flight_telemetry, passenger_state (HIGH risk rows),
 *                   hotel_inventory, connection_banks (optional), hold_decisions (optional)
 */
export function buildHubView(t, { nowMs = Date.now(), actions = {}, hub: hubCode = POLICY.hub, policyOverrides = null } = {}) {
  // What-if: a controller's assumptions replace the policy defaults for the cost model only.
  const whatIf = cleanOverrides(policyOverrides);
  const policy = Object.keys(whatIf).length ? withOverrides(whatIf) : POLICY;
  const flights = t.flight_status || [];
  const flightById = new Map(flights.map((f) => [f.key, f]));
  const telemetry = t.flight_telemetry || [];
  const telemetryById = new Map(telemetry.map((r) => [r.key, r]));
  const hotels = (t.hotel_inventory || []).map((h) => ({
    name: h.key,
    available: num(h.available_rooms, 0),
    rate: num(h.nightly_rate, 0),
    asOf: h.as_of,
  }));
  const decisionsByFlight = new Map((t.hold_decisions || []).map((d) => [d.outbound_flight_id || d.key, d]));

  // Connection banks: from Flink's connection_banks table when the pipeline is deployed,
  // otherwise aggregated here from HIGH-risk passenger_state rows.
  const bankMap = new Map();
  const candidateRows = new Map();
  if (t.connection_banks && t.connection_banks.length) {
    for (const [out, { info, banks }] of banksFromConnectionRows(t.connection_banks)) {
      bankMap.set(out, banks);
      candidateRows.set(out, info);
    }
  } else {
    for (const [out, banks] of banksFromPassengers(t.passenger_state || [])) bankMap.set(out, [...banks.values()]);
  }

  const candidates = [];
  for (const [outId, banks] of bankMap) {
    const f = flightById.get(outId) || {};
    const cr = candidateRows.get(outId) || {};
    const status = f.status || cr.outbound_status || 'UNKNOWN';
    if (GONE.has(String(status).toUpperCase())) continue;
    const destination = f.destination || cr.destination || banks[0]?.finalDestination || '?';
    const std = parseTs(f.scheduled_departure || cr.outbound_std);
    const etd = parseTs(f.estimated_departure || cr.outbound_etd) ?? std;
    const alt = std != null ? nextDeparture(flights, destination, std, outId, hubCode) : null;
    const alternativeWaitMin = alt ? Math.round((alt.std - std) / 60000) : null;
    const turnBufferMin = num(f.turn_buffer_min, undefined);
    const gateChangeMin = num(f.gate_change_min, 0);
    const baseline = evaluateHold({ banks, outboundStatus: status, alternativeWaitMin, hotels, turnBufferMin }, policy);
    const agentRow = decisionsByFlight.get(outId);
    const decision = agentDecisionFromRow(agentRow);
    const enrichedBanks = baseline.banks.map((b) => {
      const tel = telemetryById.get(b.inboundFlightId) || {};
      const inF = flightById.get(b.inboundFlightId) || {};
      return {
        ...b,
        origin: inF.origin || b.origin || null,
        inboundStage: tel.stage || inF.status || null,
        holdEndsAt: tel.hold_ends_at || null,
        inboundEta: b.inboundEta || inF.estimated_arrival || null,
      };
    });
    const verdict = actions[outId]
      ? { verdict: actions[outId].action === 'APPROVE' ? 'APPLIED' : 'OVERRIDDEN', reasons: [] }
      : guardrail(decision, baseline);
    // A decision waits on the controller when it is a hold (nothing happens until it is approved)
    // or when the guardrail asks for review; the countdown runs to DECISION_LEAD_MIN before ETD.
    const deadline = etd != null ? etd - DECISION_LEAD_MIN * 60000 : null;
    const needsAction = Boolean(decision && !actions[outId] && (String(decision.decision).toUpperCase() === 'HOLD' || verdict.verdict === 'REVIEW'));
    candidates.push({
      outboundFlightId: outId,
      destination,
      std: std != null ? new Date(std).toISOString() : null,
      etd: etd != null ? new Date(etd).toISOString() : null,
      minutesToDeparture: std != null ? Math.round((std - nowMs) / 60000) : null,
      status,
      paxAtRisk: baseline.paxAtRisk,
      banks: enrichedBanks,
      alternative: alt ? { flightId: alt.flightId, std: new Date(alt.std).toISOString(), waitMin: alternativeWaitMin } : null,
      baseline: { ...baseline, banks: undefined },
      decision,
      decisionStale: Boolean(decision && decision.paxAtRiskSeen != null && decision.paxAtRiskSeen !== baseline.paxAtRisk && !actions[outId]),
      guardrail: verdict,
      needsAction,
      deadlineAt: deadline != null ? new Date(deadline).toISOString() : null,
      minutesToDeadline: deadline != null ? Math.round((deadline - nowMs) / 60000) : null,
      turnBufferMin: turnBufferMin ?? policy.turnBufferMinutes,
      gateChangeMin,
      action: actions[outId] || null,
    });
  }
  candidates.sort((a, b) => (a.minutesToDeparture ?? 1e9) - (b.minutesToDeparture ?? 1e9));

  // Flights for the approach radar.
  const hub = AIRPORTS[hubCode] || AIRPORTS[POLICY.hub];
  const radar = [];
  for (const r of telemetry) {
    const stage = String(r.stage || '').toUpperCase();
    if (GROUND_STAGES.has(stage)) continue;
    const lat = num(r.latitude);
    const lon = num(r.longitude);
    if (lat == null || lon == null) continue;
    const f = flightById.get(r.key) || {};
    const inbound = f.destination ? f.destination === hubCode : true;
    radar.push({
      id: r.key,
      flight: String(r.key).split('-')[0],
      origin: f.origin || null,
      destination: f.destination || null,
      inbound,
      stage,
      lat,
      lon,
      distanceFromHubNm: Math.round(distanceNm(hub, [lat, lon])),
      bearingFromHub: Math.round(bearingDeg(hub, [lat, lon])),
      distanceToGoNm: num(r.distance_to_go_nm) != null ? Math.round(num(r.distance_to_go_nm)) : null,
      altitudeFt: num(r.altitude_ft),
      groundSpeedKt: num(r.ground_speed_kt) != null ? Math.round(num(r.ground_speed_kt)) : null,
      holdEndsAt: r.hold_ends_at || null,
      status: f.status || null,
      eta: f.estimated_arrival || null,
      delayMin:
        f.estimated_arrival && f.scheduled_arrival
          ? Math.round((parseTs(f.estimated_arrival) - parseTs(f.scheduled_arrival)) / 60000)
          : null,
    });
  }

  const decided = candidates.filter((c) => c.decision && String(c.decision.agentStatus || 'SUCCESS').toUpperCase() === 'SUCCESS');
  const holds = decided.filter((c) => String(c.decision.decision).toUpperCase() === 'HOLD');
  const kpis = {
    paxAtRisk: candidates.reduce((s, c) => s + c.paxAtRisk, 0),
    outboundAtRisk: candidates.length,
    flightsHolding: radar.filter((r) => r.stage === 'HOLDING').length,
    decisions: decided.length,
    holds: holds.length,
    departs: decided.length - holds.length,
    paxProtected: decided.reduce((s, c) => s + (c.decision.paxProtected || 0) + (c.baseline.paxAssisted || 0), 0),
    paxToReaccommodate: decided.reduce((s, c) => s + (c.decision.paxToReaccommodate || 0), 0),
    netBenefit: decided.reduce((s, c) => s + Math.max(0, c.decision.netBenefit || 0), 0),
    roomsToBlock: decided.reduce((s, c) => s + (c.decision.hotelRoomsToBlock || 0), 0),
    hotelRoomsAvailable: hotels.reduce((s, h) => s + h.available, 0),
    needsReview: candidates.filter((c) => c.guardrail.verdict === 'REVIEW').length,
    medianDecisionLatencyMs: median(decided.map((c) => c.decision.latencyMs).filter((x) => x != null)),
  };

  return { kpis, candidates, radar, hotels, policy, defaultPolicy: POLICY, whatIf: Object.keys(whatIf).length ? whatIf : null };
}

function median(xs) {
  if (!xs.length) return null;
  const s = [...xs].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : Math.round((s[m - 1] + s[m]) / 2);
}

/**
 * The record of a controller's approve/override, as published to ops_actions and kept in the
 * decision audit log: what the agent said, what the cost model said, and what the controller did.
 */
export function actionRecord(c, { flight, action, note = '', at = new Date().toISOString(), whatIf = null }) {
  const wi = cleanOverrides(whatIf);
  const d = c?.decision || null;
  const b = c?.baseline || null;
  return {
    outbound_flight_id: flight,
    action,
    note,
    decision: d?.decision || null,
    hold_minutes: d?.holdMinutes ?? null,
    request_id: d?.requestId || null,
    guardrail: c?.guardrail?.verdict || null,
    guardrail_reasons: (c?.guardrail?.reasons || []).join('; '),
    agent_net_benefit: d?.netBenefit ?? null,
    model_decision: b?.decision || null,
    model_hold_minutes: b?.holdMinutes ?? null,
    model_net_benefit: b?.netBenefit ?? null,
    pax_at_risk: c?.paxAtRisk ?? null,
    minutes_to_departure: c?.minutesToDeparture ?? null,
    // The what-if assumptions the controller had on (JSON), empty when none. The verdicts above
    // always use the default policy, the one the agent decides with.
    what_if: Object.keys(wi).length ? JSON.stringify(wi) : '',
    decided_by: 'ops-controller',
    at,
  };
}

/**
 * Why a card cannot be approved in bulk, or null when it can: the agent has decided, nobody has
 * acted on it, the decision is current and it matches the cost model. Bulk approval re-checks this
 * on the server, so a card that changed after the controller clicked is skipped, not approved.
 */
export function approvalBlocker(c) {
  if (!c) return 'no longer at risk';
  if (c.action) return 'already decided';
  if (!c.decision) return 'agent still deciding';
  if (c.decisionStale) return 'agent re-assessing';
  if (c.guardrail?.verdict !== 'AGREES') return 'needs review';
  return null;
}

/** Parse the what-if query parameter (JSON object of policy overrides); null when absent or bad. */
export function parseWhatIf(raw) {
  if (!raw) return null;
  try {
    const o = JSON.parse(raw);
    return o && typeof o === 'object' && !Array.isArray(o) && Object.keys(o).length ? o : null;
  } catch {
    return null;
  }
}

export { holdNeeded, passengerOutcome, POLICY };
