// Offline simulator for one airline hub (SFO by default, or any profile in HUBS, e.g. CGK).
//
// It produces rows with exactly the same table names and columns as the live
// Lightning Tables (flight_status, flight_telemetry, passenger_state, hotel_inventory,
// hold_decisions, agent_events), modelled on the airline dataset in Confluent Cloud:
// RA1xx inbound and RA6xx outbound banks, the same 15 spokes, the same partner hotels.
// Use it to demo the dashboard without Confluent credentials. Agent decisions in this
// mode come from the deterministic policy and are labelled "simulated".
//
// Pure ES module: runs in Node and in the browser.

import { AIRPORTS, bearingDeg, destinationPoint, distanceNm, formatTs, hubProfile } from './hub.mjs';
import { POLICY, evaluateHold, cheapestHotel } from './policy.mjs';
import { banksFromPassengers, nextDeparture, parseTs } from './hub.mjs';

const MIN = 60_000;
const HOLD_FIX_NM = 124;
const FINAL_APPROACH_MIN = 25;
// A gate change to a far pier: connecting passengers need this many minutes more.
const FAR_PIER_WALK_MIN = 12;

/** Disruption scenarios the dashboard can start, in menu order. */
export const SCENARIOS = Object.freeze({
  atc: 'ATC hold: three arrivals into holding',
  storm: 'Thunderstorm over the hub: up to five arrivals hold longer',
  groundstop: 'Ground stop: flights to the hub held at their origin',
  gatechange: 'Gate change: two departures move to a far pier',
});

function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
function hashStr(s) {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return h >>> 0;
}
const ymd = (ms) => new Date(ms).toISOString().slice(0, 10).replaceAll('-', '');

/**
 * A simulated start time inside the hub's connection bank, so the dashboard always has traffic:
 * `nowMs` itself while a bank is running (one hour in to 16 hours in), otherwise three hours into
 * the next bank. The bank is the 90 inbound and 90 outbound flights #buildDay lays out from the
 * profile's bankStartUtcMin.
 */
export function activeStartMs(hub, nowMs = Date.now()) {
  const profile = hubProfile(hub);
  const d0 = new Date(nowMs);
  const day = Date.UTC(d0.getUTCFullYear(), d0.getUTCMonth(), d0.getUTCDate());
  const anchors = [-1, 0, 1, 2].map((d) => day + d * 24 * 60 * MIN + profile.bankStartUtcMin * MIN);
  if (anchors.some((a) => nowMs >= a + 60 * MIN && nowMs <= a + 960 * MIN)) return nowMs;
  return anchors.find((a) => a + 60 * MIN > nowMs) + 180 * MIN;
}

export class HubSim {
  constructor({ startMs = Date.now(), speed = 1, seed = 42, initialDisruption = true, hub = 'SFO' } = {}) {
    this.profile = hubProfile(hub);
    this.hub = this.profile.code;
    this.cities = Object.keys(this.profile.spokes);
    this.seed = seed;
    this.speed = speed;
    this.simStart = startMs;
    this.realStart = Date.now();
    this.flights = new Map();
    this.paxByInbound = new Map();
    this.hotels = this.profile.hotels.map((h) => ({ ...h }));
    this.decisions = new Map(); // outbound -> hold_decisions row
    this.signatures = new Map(); // outbound -> bank signature last decided on
    this.pending = new Map(); // outbound -> { dueReal, signature }
    this.events = []; // agent_events rows
    this.locked = new Set(); // outbound flights with an applied decision
    this.activity = [];
    this.requestSeq = 0;
    const day = Date.UTC(new Date(startMs).getUTCFullYear(), new Date(startMs).getUTCMonth(), new Date(startMs).getUTCDate());
    for (const d of [-1, 0, 1]) this.#buildDay(day + d * 24 * 60 * MIN);
    this.lastHotelDrain = startMs;
    if (initialDisruption) this.injectDisruption({ count: 3, minHold: 40, maxHold: 85, immediate: true, label: `${this.profile.weather}: ${this.hub} arrivals in holding` });
  }

  now() {
    return this.simStart + (Date.now() - this.realStart) * this.speed;
  }

  setSpeed(speed) {
    const now = this.now();
    this.simStart = now;
    this.realStart = Date.now();
    this.speed = speed;
  }

  #buildDay(dayMs) {
    // Flight date D: the bank starts at the profile's hour (SFO: 19:00 UTC on D-1, like the live dataset).
    const anchor = dayMs + this.profile.bankStartUtcMin * MIN;
    const date = ymd(dayMs);
    const r = mulberry32(hashStr(`${this.seed}-${date}`));
    for (let i = 0; i < 90; i++) {
      const city = this.cities[i % this.cities.length];
      const sta = anchor + 2 * MIN + Math.round(i * 11.5 * MIN);
      const std = sta - this.profile.spokes[city] * MIN;
      const x = r();
      const depDelay = x < 0.65 ? Math.round(-4 + r() * 12) : x < 0.9 ? Math.round(10 + r() * 30) : Math.round(45 + r() * 60);
      const enroute = Math.round(-6 + r() * 14);
      this.flights.set(`RA${101 + i}-${date}`, {
        id: `RA${101 + i}-${date}`, origin: city, destination: this.hub, std, sta,
        etd: std + depDelay * MIN, eta: sta + (depDelay + enroute) * MIN, holdUntil: null, heldMinutes: 0,
      });
    }
    for (let j = 0; j < 90; j++) {
      const city = this.cities[j % this.cities.length];
      const std = anchor + 32 * MIN + Math.round(j * 12.6 * MIN);
      const sta = std + this.profile.spokes[city] * MIN;
      const late = r() < 0.15 ? Math.round(5 + r() * 20) : 0;
      this.flights.set(`RA${601 + j}-${date}`, {
        id: `RA${601 + j}-${date}`, origin: this.hub, destination: city, std, sta,
        etd: std + late * MIN, eta: sta + late * MIN, holdUntil: null, heldMinutes: 0,
        // Minutes of slack before this aircraft's next rotation: 5 to 44, fixed per flight number.
        turnBufferMin: 5 + ((j * 37) % 40),
      });
    }
  }

  #outboundsBetween(fromMs, toMs) {
    const out = [];
    for (const f of this.flights.values()) if (f.origin === this.hub && f.std >= fromMs && f.std <= toMs) out.push(f);
    return out;
  }

  #passengers(inbound) {
    if (this.paxByInbound.has(inbound.id)) return this.paxByInbound.get(inbound.id);
    const r = mulberry32(hashStr(`${this.seed}-pax-${inbound.id}`));
    const options = this.#outboundsBetween(inbound.sta + 45 * MIN, inbound.sta + 150 * MIN);
    const n = options.length ? 26 + Math.floor(r() * 22) : 0;
    const num = inbound.id.slice(2, inbound.id.indexOf('-'));
    const date = inbound.id.slice(-4);
    const pax = [];
    for (let k = 0; k < n; k++) {
      const out = options[Math.floor(r() * options.length)];
      const seat = () => `${1 + Math.floor(r() * 32)}${'ABCDEF'[Math.floor(r() * 6)]}`;
      pax.push({ key: `P-${date}-${num}-${String(k * 3 + 1).padStart(3, '0')}`, inbound: inbound.id, outbound: out.id, inSeat: seat(), outSeat: seat() });
    }
    this.paxByInbound.set(inbound.id, pax);
    return pax;
  }

  /** Put airborne inbound flights that are due soon into a holding pattern. */
  injectDisruption({ count = 3, minHold = 30, maxHold = 75, immediate = false, aheadMin = 25, label = `ATC ground delay program at ${this.hub}: arrivals holding` } = {}) {
    const now = this.now();
    const r = mulberry32(hashStr(`${this.seed}-wx-${Math.floor(now / MIN)}`));
    const eligible = [...this.flights.values()]
      .filter((f) => f.destination === this.hub && f.etd < now && f.eta > now + 5 * MIN && !f.holdUntil)
      .filter((f) => { const fix = this.#fixTime(f); return fix > now - 15 * MIN && fix < now + aheadMin * MIN; })
      .sort((a, b) => a.eta - b.eta)
      .slice(0, count + 2);
    const picked = [];
    while (picked.length < count && eligible.length) picked.push(eligible.splice(Math.floor(r() * eligible.length), 1)[0]);
    for (const f of picked) {
      const holdLen = Math.round(minHold + r() * (maxHold - minHold));
      f.preHoldEta = f.eta;
      f.holdFrom = immediate ? now : Math.max(now, this.#fixTime(f));
      f.holdUntil = f.holdFrom + holdLen * MIN;
      f.eta = Math.max(f.eta, f.holdUntil + FINAL_APPROACH_MIN * MIN);
    }
    if (picked.length) this.#log('disruption', `${label}: ${picked.map((f) => f.id.split('-')[0]).join(', ')}`);
    return picked.map((f) => f.id);
  }

  /**
   * Start a disruption scenario (see SCENARIOS). Returns what changed, or null for an unknown name.
   * storm: a longer, wider wave of holding than the ATC hold. groundstop: flights to the hub that
   * have not left yet wait 30-60 min at their origin. gatechange: the two departures with the most
   * connecting passengers on fair connections move to a far pier, so those connections get tight.
   */
  scenario(name) {
    if (!Object.hasOwn(SCENARIOS, name)) return null;
    const now = this.now();
    const r = mulberry32(hashStr(`${this.seed}-${name}-${Math.floor(now / MIN)}`));
    let flights = [];
    if (name === 'atc') flights = this.injectDisruption({ count: 3, minHold: 30, maxHold: 70 });
    if (name === 'storm') {
      flights = this.injectDisruption({ count: 5, minHold: 35, maxHold: 85, aheadMin: 50, label: `Thunderstorm cell over ${this.hub}: arrivals in holding` });
    }
    if (name === 'groundstop') {
      const due = [...this.flights.values()]
        .filter((f) => f.destination === this.hub && f.etd > now && f.etd <= now + 90 * MIN && !f.groundStopMin)
        .sort((a, b) => a.etd - b.etd)
        .slice(0, 5);
      for (const f of due) {
        const d = Math.round(30 + r() * 30);
        f.groundStopMin = d;
        f.etd += d * MIN;
        f.eta += d * MIN;
      }
      flights = due.map((f) => f.id);
      if (due.length) this.#log('disruption', `ATC ground stop for ${this.hub}: ${due.map((f) => `${f.id.split('-')[0]} (${f.origin}, +${f.groundStopMin} min)`).join(', ')} held at origin`);
    }
    if (name === 'gatechange') {
      const fair = new Map();
      for (const p of this.#passengerState(now)) {
        if (p.connection_minutes < POLICY.riskThresholdMinutes || p.connection_minutes > POLICY.riskThresholdMinutes + FAR_PIER_WALK_MIN + 10) continue;
        fair.set(p.connecting_flight_id, (fair.get(p.connecting_flight_id) || 0) + 1);
      }
      const picked = [...fair]
        .map(([id, n]) => [this.flights.get(id), n])
        .filter(([f]) => f && !f.walkPenaltyMin && !this.locked.has(f.id) && f.etd > now + 30 * MIN)
        .sort((a, b) => b[1] - a[1] || a[0].etd - b[0].etd)
        .slice(0, 2);
      for (const [f] of picked) f.walkPenaltyMin = FAR_PIER_WALK_MIN;
      flights = picked.map(([f]) => f.id);
      if (picked.length) this.#log('disruption', `Gate change: ${picked.map(([f, n]) => `${f.id.split('-')[0]} to ${f.destination} (${n} connecting)`).join(', ')} moved to a far pier, ${FAR_PIER_WALK_MIN} min more to walk`);
    }
    return { scenario: name, label: SCENARIOS[name], flights };
  }

  #fixTime(f) {
    // Time the flight reaches the holding fix on its original track.
    const total = distanceNm(AIRPORTS[f.origin], AIRPORTS[this.hub]);
    const frac = Math.max(0, (total - HOLD_FIX_NM) / total);
    return f.etd + frac * ((f.preHoldEta ?? f.eta) - f.etd);
  }

  #log(kind, text) {
    this.activity.unshift({ ts: new Date(this.now()).toISOString(), kind, text });
    this.activity.length = Math.min(this.activity.length, 40);
  }

  #telemetry(f, now) {
    const from = AIRPORTS[f.origin];
    const to = AIRPORTS[f.destination];
    const total = distanceNm(from, to);
    const base = { key: f.id, as_of: formatTs(now), hold_ends_at: null, vertical_speed_fpm: 0 };
    if (now < f.etd) return { ...base, stage: 'SCHEDULED', latitude: from[0], longitude: from[1], altitude_ft: 0, ground_speed_kt: 0, heading_deg: bearingDeg(from, to), distance_to_go_nm: total };
    if (now >= f.eta) return { ...base, stage: 'LANDED', latitude: to[0], longitude: to[1], altitude_ft: 0, ground_speed_kt: 0, heading_deg: 0, distance_to_go_nm: 0 };
    const inbound = f.destination === this.hub;
    let togo;
    let stage;
    if (inbound && f.holdUntil && now < f.holdUntil + FINAL_APPROACH_MIN * MIN) {
      const fixAt = Math.min(f.holdFrom ?? this.#fixTime(f), f.holdUntil);
      if (now < fixAt) togo = HOLD_FIX_NM + (total - HOLD_FIX_NM) * (1 - (now - f.etd) / Math.max(MIN, fixAt - f.etd));
      else if (now < f.holdUntil) {
        const fix = destinationPoint(to, bearingDeg(to, from), HOLD_FIX_NM);
        const ang = ((now / 1000) * 2) % 360;
        const [lat, lon] = destinationPoint(fix, ang, 7);
        return { ...base, stage: 'HOLDING', latitude: lat, longitude: lon, altitude_ft: 32980, ground_speed_kt: 230, heading_deg: (ang + 90) % 360, distance_to_go_nm: distanceNm([lat, lon], to), hold_ends_at: formatTs(f.holdUntil) };
      } else togo = HOLD_FIX_NM * (1 - (now - f.holdUntil) / (f.eta - f.holdUntil));
    } else {
      togo = total * (1 - (now - f.etd) / (f.eta - f.etd));
    }
    togo = Math.max(0, Math.min(total, togo));
    const flown = total - togo;
    const [lat, lon] = destinationPoint(from, bearingDeg(from, to), flown);
    const minsIn = (now - f.etd) / MIN;
    const minsLeft = (f.eta - now) / MIN;
    let alt = 37000;
    if (minsIn < 18) { stage = 'CLIMBING'; alt = Math.round(1500 + minsIn * 1950); }
    else if (minsLeft < 25 || togo < 110) { stage = 'DESCENDING'; alt = Math.round(Math.max(1200, Math.min(minsLeft, togo / 4.4) * 1450)); }
    else stage = 'CRUISING';
    return {
      ...base, stage, latitude: lat, longitude: lon, altitude_ft: alt,
      ground_speed_kt: stage === 'CRUISING' ? 440 : stage === 'CLIMBING' ? 300 : 260,
      vertical_speed_fpm: stage === 'CLIMBING' ? 1900 : stage === 'DESCENDING' ? -1500 : 0,
      heading_deg: bearingDeg([lat, lon], to), distance_to_go_nm: togo,
    };
  }

  #status(f, now) {
    const inbound = f.destination === this.hub;
    const late = (f.eta - f.sta) / MIN;
    if (now >= f.eta) return 'LANDED';
    if (now >= f.etd) return inbound ? (late > 15 ? 'DELAYED' : 'ON_TIME') : 'DEPARTED';
    if (!inbound && now >= f.etd - 30 * MIN) return 'BOARDING';
    return (f.etd - f.std) / MIN > 15 ? 'DELAYED' : 'ON_TIME';
  }

  /** Advance the simulated hub: hotels, agent decisions. Call about once per second. */
  tick() {
    const now = this.now();
    // Other carriers keep booking the partner hotels during a disruption.
    while (now - this.lastHotelDrain > 2 * MIN) {
      this.lastHotelDrain += 2 * MIN;
      for (const h of this.hotels) if (h.rooms > 0 && Math.random() < 0.5) h.rooms -= 1;
    }
    this.#runAgent(now);
  }

  #window(now) {
    return [...this.flights.values()].filter((f) => f.eta > now - 6 * 60 * MIN && f.std < now + 18 * 60 * MIN);
  }

  #flightRows(now) {
    return this.#window(now).map((f) => ({
      key: f.id, origin: f.origin, destination: f.destination,
      scheduled_departure: formatTs(f.std), scheduled_arrival: formatTs(f.sta),
      estimated_departure: formatTs(f.etd), estimated_arrival: formatTs(f.eta), status: this.#status(f, now),
      ...(f.turnBufferMin != null ? { turn_buffer_min: f.turnBufferMin } : {}),
      ...(f.walkPenaltyMin ? { gate_change_min: f.walkPenaltyMin } : {}),
    }));
  }

  tables() {
    const now = this.now();
    const window = this.#window(now);
    const flight_status = this.#flightRows(now);
    const flight_telemetry = window
      .filter((f) => f.etd - 30 * MIN < now && f.eta + 20 * MIN > now)
      .map((f) => this.#telemetry(f, now));
    return {
      flight_status,
      flight_telemetry,
      passenger_state: this.#passengerState(now),
      hotel_inventory: this.hotels.map((h) => ({ key: h.name, available_rooms: h.rooms, nightly_rate: h.rate.toFixed(2), as_of: formatTs(now) })),
      hold_decisions: [...this.decisions.values()],
    };
  }

  #passengerState(now) {
    const rows = [];
    for (const inbound of this.flights.values()) {
      if (inbound.destination !== this.hub || inbound.eta < now - 20 * MIN || inbound.sta > now + 5 * 60 * MIN) continue;
      for (const p of this.#passengers(inbound)) {
        const out = this.flights.get(p.outbound);
        if (!out || out.etd <= now) continue;
        // A gate change to a far pier eats into every connection to that flight.
        const conn = Math.round((out.etd - inbound.eta) / MIN) - (out.walkPenaltyMin || 0);
        rows.push({
          key: p.key, inbound_flight_id: inbound.id, inbound_seat: p.inSeat, connecting_flight_id: out.id,
          connecting_seat: p.outSeat, final_destination: out.destination, connection_minutes: conn,
          risk: conn < POLICY.riskThresholdMinutes ? 'HIGH' : 'OK', inbound_estimated_arrival: formatTs(inbound.eta),
        });
      }
    }
    return rows;
  }

  passenger(id) {
    const now = this.now();
    return this.#passengerState(now).find((p) => p.key === id) || null;
  }

  samplePassengers(n = 5) {
    return this.#passengerState(this.now()).filter((p) => p.risk === 'HIGH').slice(0, n).map((p) => p.key);
  }

  #runAgent(now) {
    let flightRows = null;
    const pax = this.#passengerState(now);
    const banksByOut = banksFromPassengers(pax);
    const realNow = Date.now();
    for (const [outId, banksMap] of banksByOut) {
      const out = this.flights.get(outId);
      if (!out || out.etd <= now || this.locked.has(outId)) continue;
      const banks = [...banksMap.values()];
      const sig = banks.map((b) => `${b.inboundFlightId}:${b.pax}:${Math.floor(b.connectionMin / 5)}`).sort().join('|');
      if (this.signatures.get(outId) === sig) continue;
      const p = this.pending.get(outId);
      if (p && p.signature === sig) {
        if (realNow < p.dueReal) continue;
        flightRows ||= this.#flightRows(now);
        this.#decide(out, banks, flightRows, p, now);
        this.signatures.set(outId, sig);
        this.pending.delete(outId);
      } else {
        // Agent latency: model + tool calls, 1.5-4 s.
        this.pending.set(outId, { signature: sig, dueReal: realNow + 1500 + Math.random() * 2500, triggeredReal: realNow });
      }
    }
  }

  #decide(out, banks, flightRows, pending, now) {
    const alt = nextDeparture(flightRows, out.destination, out.std, out.id, this.hub);
    const alternativeWaitMin = alt ? Math.round((alt.std - out.std) / MIN) : null;
    const hotels = this.hotels.map((h) => ({ name: h.name, available: h.rooms, rate: h.rate }));
    const b = evaluateHold({ banks, outboundStatus: this.#status(out, now), alternativeWaitMin, hotels, turnBufferMin: out.turnBufferMin });
    const requestId = `${out.id}-${(++this.requestSeq).toString(36).padStart(4, '0')}`;
    const flight = out.id.split('-')[0];
    const altFlight = alt ? alt.flightId.split('-')[0] : null;
    // Passengers get the local time of their new flight.
    const altTime = alt ? `${new Date(alt.std + this.profile.tz.offsetMin * MIN).toISOString().slice(11, 16)} ${this.profile.tz.label}` : null;
    const hotelName = b.hotel?.name || null;
    const inbound = b.banks.map((x) => `${x.inboundFlightId.split('-')[0]} (${x.pax} pax, ${x.connectionMin} min)`).join(', ');
    const rationale =
      b.decision === 'HOLD' && b.partialHold
        ? (() => {
            const sprintBanks = b.banks.filter((x) => x.holdNeededMin > b.holdMinutes && x.holdNeededMin - POLICY.sprintMinutes <= b.holdMinutes);
            const fullBanks = b.banks.filter((x) => x.holdNeededMin > 0 && x.holdNeededMin <= b.holdMinutes);
            const made = b.paxProtected - fullBanks.reduce((n, x) => n + x.pax, 0);
            const list = (xs) => xs.map((x) => `${x.inboundFlightId.split('-')[0]} (${x.pax} pax, needs ${x.holdNeededMin} min)`).join(', ');
            return `Partial hold: ${flight} waits ${b.holdMinutes} min${fullBanks.length ? `, enough for ${list(fullBanks)}` : ''}. A fast-track escort rushes the ${b.paxSprinting} passengers from ${list(sprintBanks)}; about ${made} make it. A full hold would cost more than it saves. The other ${b.paxToReaccommodate} keep a seat on ${altFlight || 'the next departure'}. Hold cost $${b.holdCost.toLocaleString('en-US')}, net benefit $${b.netBenefit.toLocaleString('en-US')}.`;
          })()
        : b.decision === 'HOLD'
        ? `Holding ${flight} ${b.holdMinutes} min protects ${b.paxProtected} connecting passengers from ${inbound}. Misconnecting costs $${b.misconnectCostPerPax}/pax${b.overnight ? ' incl. an overnight hotel' : ''}; the hold costs $${b.holdCost.toLocaleString('en-US')}. Net benefit $${b.netBenefit.toLocaleString('en-US')}.`
        : b.paxToReaccommodate > 0
          ? `No hold within the ${b.maxHoldMinutes} min cap pays off: ${b.paxToReaccommodate} passengers from ${inbound} need ${b.banks.map((x) => x.holdNeededMin).sort((x, y) => x - y)[0]}+ min. Rebook them now on ${altFlight || 'the next departure'}${b.overnight && hotelName ? ` and block rooms at ${hotelName}` : ''} before inventory runs out.`
          : `All ${b.paxAssisted} at-risk passengers can make it with a gate-to-gate escort; no hold needed.`;
    const json = {
      decision: b.decision, hold_minutes: b.holdMinutes, pax_protected: b.paxProtected, pax_to_reaccommodate: b.paxToReaccommodate,
      misconnect_cost_per_pax_usd: b.misconnectCostPerPax, hold_cost_usd: b.holdCost, misconnect_cost_avoided_usd: b.misconnectCostAvoided,
      net_benefit_usd: b.netBenefit, alternative_flight_id: alt?.flightId || null, hotel_name: b.overnight ? hotelName : null,
      hotel_rooms_to_block: b.hotelRoomsToBlock, confidence: b.decision === 'HOLD' ? 0.86 : 0.9, rationale,
      passenger_message_protected: `Good news: ${flight} to ${out.destination} is being held for you. An agent will meet you at the gate. Please go straight to your connecting gate when you land.`,
      passenger_message_reaccommodated: `Your inbound flight is delayed and you will miss ${flight}. We have already rebooked you on ${altFlight || 'the next flight'}${altTime ? ` at ${altTime}` : ''}${b.overnight && hotelName ? ` and reserved a room at ${hotelName}` : ''}. No action needed.`,
    };
    const row = {
      key: out.id, outbound_flight_id: out.id, request_id: requestId, pax_at_risk: b.paxAtRisk, agent_status: 'SUCCESS',
      decision: json.decision, hold_minutes: json.hold_minutes, pax_protected: json.pax_protected, pax_to_reaccommodate: json.pax_to_reaccommodate,
      misconnect_cost_per_pax_usd: json.misconnect_cost_per_pax_usd, hold_cost_usd: json.hold_cost_usd,
      misconnect_cost_avoided_usd: json.misconnect_cost_avoided_usd, net_benefit_usd: json.net_benefit_usd,
      alternative_flight_id: json.alternative_flight_id, hotel_name: json.hotel_name, hotel_rooms_to_block: json.hotel_rooms_to_block,
      confidence: json.confidence, rationale, passenger_message_protected: json.passenger_message_protected,
      passenger_message_reaccommodated: json.passenger_message_reaccommodated, raw_response: JSON.stringify(json),
      decided_at: formatTs(now), latency_ms: Date.now() - pending.triggeredReal, simulated: true,
    };
    this.decisions.set(out.id, row);
    this.#trace(requestId, out, b, alt, hotels, json);
    const summary =
      b.decision === 'HOLD'
        ? `HOLD ${b.holdMinutes} min${b.partialHold ? ' (partial, fast-track)' : ''}, ${b.paxProtected + b.paxAssisted} pax protected`
        : b.paxToReaccommodate > 0
          ? `DEPART ON TIME, ${b.paxToReaccommodate} pax rebooked before landing`
          : `DEPART ON TIME, ${b.paxAssisted} pax make it with an escort`;
    this.#log('decision', `${flight} → ${out.destination}: ${summary}`);
  }

  #trace(requestId, out, b, alt, hotels, json) {
    const base = { agent_name: 'hold_or_go_agent', job_id: 'sim', request_id: requestId, statement_name: 'cg-run-hold-or-go-agent' };
    const ids = b.banks.map((x) => `'${x.inboundFlightId}'`).join(', ');
    const now = this.now();
    const trigger = b.banks[0];
    const steps = [
      ['CHAT_MESSAGES', { role: 'user', content: `Connection bank changed at ${this.hub}. Inbound ${trigger.inboundFlightId} -> outbound ${out.id} to ${out.destination} (STD ${formatTs(out.std).slice(0, 19)} UTC): ${trigger.pax} connecting passengers, connection ${trigger.connectionMin} min, hold needed ${trigger.holdNeededMin} min. Current time ${formatTs(now).slice(0, 19)} UTC. Decide Hold-or-Go for outbound flight ${out.id} considering ALL its at-risk banks.` }],
      ['TOOL_CALL_REQUEST', { tool: 'queryData', arguments: { topic_name: 'connection_banks', query: `SELECT * FROM "connection_banks" WHERE "outbound_flight_id" = '${out.id}'`, max_result_rows: 50 } }],
      ['TOOL_RESPONSE', { rows: b.banks.map((x) => ({ key: `${out.id}|${x.inboundFlightId}`, inbound_flight_id: x.inboundFlightId, pax: x.pax, connection_min: x.connectionMin, hold_needed_min: x.holdNeededMin })) }],
      ['TOOL_CALL_REQUEST', { tool: 'queryData', arguments: { topic_name: 'flight_telemetry', query: `SELECT "key","stage","distance_to_go_nm","hold_ends_at" FROM "flight_telemetry" WHERE "key" IN (${ids})`, max_result_rows: 10 } }],
      ['TOOL_RESPONSE', { rows: b.banks.map((x) => { const f = this.flights.get(x.inboundFlightId); const tel = f ? this.#telemetry(f, now) : {}; return { key: x.inboundFlightId, stage: tel.stage || null, distance_to_go_nm: tel.distance_to_go_nm != null ? Math.round(tel.distance_to_go_nm) : null, hold_ends_at: tel.hold_ends_at || null }; }) }],
      ['TOOL_CALL_REQUEST', { tool: 'queryData', arguments: { topic_name: 'flight_status', query: `SELECT "key","scheduled_departure","status" FROM "flight_status" WHERE "origin" = '${this.hub}' AND "destination" = '${out.destination}' AND "scheduled_departure" > '${formatTs(out.std)}' ORDER BY "scheduled_departure" ASC LIMIT 2`, max_result_rows: 2 } }],
      ['TOOL_RESPONSE', { rows: alt ? [{ key: alt.flightId, scheduled_departure: formatTs(alt.std), status: 'ON_TIME' }] : [] }],
    ];
    if (b.overnight) {
      steps.push(['TOOL_CALL_REQUEST', { tool: 'queryData', arguments: { topic_name: 'hotel_inventory', query: 'SELECT "key","available_rooms","nightly_rate" FROM "hotel_inventory" WHERE "available_rooms" > 0 ORDER BY "nightly_rate" ASC', max_result_rows: 5 } }]);
      steps.push(['TOOL_RESPONSE', { rows: hotels.filter((h) => h.available > 0).map((h) => ({ key: h.name, available_rooms: h.available, nightly_rate: h.rate })) }]);
    }
    steps.push(['MODEL_RESPONSE', json]);
    steps.forEach(([type, data], i) => this.events.push({ ...base, iteration: i, type, data: JSON.stringify(data), metrics: null }));
    if (this.events.length > 3000) this.events.splice(0, this.events.length - 3000);
  }

  trace(requestId) {
    return this.events.filter((e) => e.request_id === requestId).sort((a, b) => a.iteration - b.iteration);
  }

  /** Controller approves the agent's decision: apply the hold or block hotel rooms. */
  approve(outboundId) {
    const d = this.decisions.get(outboundId);
    const f = this.flights.get(outboundId);
    if (!d || !f) return { ok: false, error: 'No decision for this flight' };
    if (d.decision === 'HOLD' && d.hold_minutes > 0) {
      f.etd = f.std + Math.max((f.etd - f.std) / MIN, d.hold_minutes) * MIN;
      f.eta = f.sta + (f.etd - f.std);
      f.heldMinutes = d.hold_minutes;
    }
    if (d.hotel_name && d.hotel_rooms_to_block > 0) {
      const h = this.hotels.find((x) => x.name === d.hotel_name);
      if (h) h.rooms = Math.max(0, h.rooms - d.hotel_rooms_to_block);
    }
    this.locked.add(outboundId);
    this.#log('action', `Approved: ${outboundId.split('-')[0]} ${d.decision === 'HOLD' ? `held ${d.hold_minutes} min` : `departs on time, ${d.pax_to_reaccommodate} rebooked`}${d.hotel_rooms_to_block ? `, ${d.hotel_rooms_to_block} rooms blocked` : ''}`);
    return { ok: true };
  }

  override(outboundId, note = '') {
    this.locked.add(outboundId);
    this.#log('action', `Overridden by controller: ${outboundId.split('-')[0]}${note ? ` (${note})` : ''}`);
    return { ok: true };
  }
}

export { cheapestHotel, parseTs };
