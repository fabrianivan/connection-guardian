import { AIRPORTS, bearingDeg, distanceNm } from '/shared/hub.mjs';

const $ = (id) => document.getElementById(id);
const esc = (v) =>
  String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
const flightNo = (id) => String(id || '').split('-')[0];
const hhmm = (v) => {
  if (!v) return '–';
  const s = String(v);
  const d = /\dT\d/.test(s) || s.endsWith('Z') ? new Date(s) : new Date(`${s.slice(0, 19).replace(' ', 'T')}Z`);
  return Number.isNaN(d.getTime()) ? s.slice(11, 16) : d.toISOString().slice(11, 16);
};
const money = (n) => (n == null ? '–' : `$${Math.round(n).toLocaleString('en-US')}`);
const signed = (n) => (n > 0 ? `+${n}` : `${n}`);

let state = null;
let inflight = false;

async function refresh() {
  if (inflight) return;
  inflight = true;
  try {
    const res = await fetch('/api/state');
    state = await res.json();
    render(state);
  } catch (e) {
    $('mode').textContent = 'server unreachable';
    $('mode').className = 'badge';
  } finally {
    inflight = false;
  }
}

function render(s) {
  renderHeader(s);
  renderKpis(s);
  renderRadar(s.radar || []);
  renderQueue(s);
  renderHotels(s.hotels || [], s.kpis);
  renderActivity(s.activity || []);
}

function renderHeader(s) {
  const live = s.mode === 'live';
  $('mode').className = `badge ${live ? 'live' : 'sim'}`;
  $('mode').textContent = live
    ? `LIVE · Lightning Tables via ${s.transport === 'mcp' ? 'Real-Time Context Engine' : 'Query API'}`
    : 'SIMULATION · no Confluent credentials';
  $('clock').textContent = `${new Date(s.now).toISOString().slice(11, 19)} UTC`;
  const st = s.status || {};
  const age = st.lastRefresh ? Math.max(0, Math.round((Date.now() - Date.parse(st.lastRefresh)) / 1000)) : null;
  const errs = Object.keys(st.errors || {});
  $('fresh').textContent = live
    ? `${age != null ? `refreshed ${age}s ago` : 'loading…'}${st.latencyMs != null ? ` · Lightning p50 ${st.latencyMs} ms` : ''}${errs.length ? ` · ⚠ ${errs.join(', ')}` : ''}`
    : 'simulated hub (same tables and columns as live)';
  $('simControls').hidden = live;
}

function kpi(label, value, hint = '', cls = '') {
  return `<div class="kpi ${cls}"><div class="label">${esc(label)}</div><div class="value">${value}</div><div class="hint">${hint}</div></div>`;
}

function renderKpis(s) {
  const k = s.kpis || {};
  $('kpis').innerHTML = [
    kpi('Connecting pax at risk', k.paxAtRisk ?? 0, `on ${k.outboundAtRisk ?? 0} outbound flights`, k.paxAtRisk ? 'alert' : ''),
    kpi('Arrivals holding', k.flightsHolding ?? 0, 'from flight_telemetry', k.flightsHolding ? 'alert' : ''),
    kpi('Agent decisions', k.decisions ?? 0, `${k.holds ?? 0} hold · ${k.departs ?? 0} go${k.needsReview ? ` · <span class="tag hold">${k.needsReview} to review</span>` : ''}`),
    kpi('Pax protected', k.paxProtected ?? 0, `${k.paxToReaccommodate ?? 0} rebooked before landing`, 'good'),
    kpi('Net cost avoided', money(k.netBenefit ?? 0), 'vs letting connections misconnect', 'good'),
    kpi('Hotel rooms left', k.hotelRoomsAvailable ?? 0, `${k.roomsToBlock ?? 0} to block for rebooked pax${k.medianDecisionLatencyMs ? ` · decision p50 ${(k.medianDecisionLatencyMs / 1000).toFixed(1)} s` : ''}`),
  ].join('');
}

const R = 185;
const MAXNM = 2600;
// Log scale: spreads out the busy airspace near the hub while still fitting the transcons.
const rScale = (nm) => (R * Math.log1p(Math.min(nm, MAXNM) / 40)) / Math.log1p(MAXNM / 40);
const xy = (bearing, nm) => [rScale(nm) * Math.sin((bearing * Math.PI) / 180), -rScale(nm) * Math.cos((bearing * Math.PI) / 180)];

function radarBase() {
  const hub = AIRPORTS.SFO;
  let g = '';
  for (const nm of [100, 500, 1000, 2000]) {
    const r = rScale(nm);
    // Labels sit on the south-west diagonal (open Pacific): no spoke airports there to collide with.
    const d = r * Math.SQRT1_2;
    g += `<circle class="ring" r="${r.toFixed(1)}"/><text class="ring-label" x="${(-d - 2).toFixed(1)}" y="${(d + 9).toFixed(1)}" text-anchor="end">${nm} nm</text>`;
  }
  for (const [code, pos] of Object.entries(AIRPORTS)) {
    if (code === 'SFO') continue;
    const [x, y] = xy(bearingDeg(hub, pos), distanceNm(hub, pos));
    g += `<text class="spoke" x="${x.toFixed(1)}" y="${y.toFixed(1)}" text-anchor="middle">${code}</text>`;
  }
  return `${g}<circle class="hub" r="4"/><text class="spoke" y="14" text-anchor="middle" fill="#38d3f2">SFO</text>`;
}
const RADAR_BASE = radarBase();

function renderRadar(radar) {
  let planes = '';
  const holding = [];
  for (const f of radar) {
    const [x, y] = xy(f.bearingFromHub, f.distanceFromHubNm);
    const cls = f.stage === 'HOLDING' ? 'hold' : f.inbound ? 'in' : 'out';
    const title = `${f.flight} ${f.origin || ''}→${f.destination || ''} · ${f.stage} · ${f.distanceFromHubNm} nm from SFO${f.holdEndsAt ? ` · hold ends ${hhmm(f.holdEndsAt)}` : ''}`;
    if (cls === 'hold') {
      holding.push(f);
      planes += `<circle class="hold-ring" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="6"/>`;
      planes += `<text class="plane-label" x="${(x + 7).toFixed(1)}" y="${(y - 6).toFixed(1)}">${esc(f.flight)}</text>`;
    }
    planes += `<circle class="plane ${cls}" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${cls === 'hold' ? 4 : 3}"><title>${esc(title)}</title></circle>`;
  }
  $('radar').innerHTML = RADAR_BASE + planes;
  $('radarNote').textContent = `${radar.length} airborne · flight_telemetry`;
  $('holdingList').innerHTML = holding
    .sort((a, b) => String(a.holdEndsAt).localeCompare(String(b.holdEndsAt)))
    .map((f) => `<div class="holding-item"><span><b>${esc(f.flight)}</b> from ${esc(f.origin || '?')} · ${f.distanceFromHubNm} nm out</span><span>holding until <b>${hhmm(f.holdEndsAt)}</b></span></div>`)
    .join('');
}

function bankRow(b, policy, maxHold) {
  const need = b.holdNeededMin;
  const cls = need <= 0 ? 'ok' : need <= maxHold ? 'hold' : 'bad';
  const color = need <= 0 ? 'var(--green)' : need <= maxHold ? 'var(--amber)' : 'var(--red)';
  const pct = Math.min(100, Math.max(4, (Math.max(0, need) / 60) * 100));
  const needText = need <= 0 ? 'escort only' : `needs ${need} min hold`;
  const stage = b.inboundStage === 'HOLDING' ? `<span class="tag hold">holding → ${hhmm(b.holdEndsAt)}</span>` : b.inboundStage ? `<span class="tag">${esc(String(b.inboundStage).toLowerCase())}</span>` : '';
  return `<div class="bank">
    <span class="in-id">${esc(flightNo(b.inboundFlightId))} <span class="muted">${esc(b.origin || '')}</span></span>
    <span><span class="num"><b>${b.pax}</b> pax · conn ${signed(b.connectionMin)} min · </span><span class="tag ${cls}">${needText}</span> ${stage}
      <div class="bar" title="hold needed vs ${maxHold} min cap"><span style="width:${pct}%;background:${color}"></span></div></span>
    <span class="muted small">ETA ${hhmm(b.inboundEta)}</span>
  </div>`;
}

function guardLine(c) {
  const g = c.guardrail || {};
  if (g.verdict === 'APPLIED') return `<span class="applied">✓ Approved by controller${c.action?.published ? ` · sent to <span class="mono">${esc(c.action.topic)}</span>` : ''}</span>`;
  if (g.verdict === 'OVERRIDDEN') return `<span class="review">✋ Overridden by controller</span>`;
  if (g.verdict === 'AGREES') return `<span class="ok">✓ Matches the cost-model guardrail</span>`;
  if (g.verdict === 'REVIEW') return `<span class="review">⚠ Needs review: ${esc(g.reasons.join('; '))}</span>`;
  return `<span class="muted">${esc(g.reasons?.[0] || '')}</span>`;
}

function card(c, policy) {
  const d = c.decision;
  const b = c.baseline;
  const kind = !d ? 'pending' : String(d.decision).toUpperCase() === 'HOLD' ? 'hold' : 'go';
  const mins = c.minutesToDeparture;
  const when = mins == null ? '' : mins >= 0 ? `departs in <b>${mins} min</b>` : `<b>${-mins} min</b> past STD`;
  const verdict = !d
    ? `<div class="verdict pending"><div class="big">DECIDING…</div><div class="small">cost model: ${b.decision === 'HOLD' ? `hold ${b.holdMinutes} min` : 'go'}</div></div>`
    : kind === 'hold'
      ? `<div class="verdict hold"><div class="big">HOLD ${d.holdMinutes} MIN</div><div class="small">new ETD ${c.std ? hhmm(new Date(Date.parse(c.std) + d.holdMinutes * 60000).toISOString()) : '–'}</div></div>`
      : `<div class="verdict go"><div class="big">DEPART ON TIME</div><div class="small">${d.paxToReaccommodate ? 'rebook before landing' : 'escort, no hold needed'}</div></div>`;
  const metrics = d
    ? `<div class="metrics">
        <span>protected <b>${(d.paxProtected || 0) + (b.paxAssisted || 0)}</b></span>
        <span>rebook <b>${d.paxToReaccommodate ?? 0}</b>${d.paxToReaccommodate && d.alternativeFlightId ? ` → ${esc(flightNo(d.alternativeFlightId))}` : ''}</span>
        <span>net <b>${money(d.netBenefit)}</b></span>
        ${d.hotelRoomsToBlock ? `<span>rooms <b>${d.hotelRoomsToBlock}</b> @ ${esc(d.hotelName || '?')}</span>` : ''}
        <span class="muted">misconnect ${money(d.misconnectCostPerPax)}/pax</span>
      </div>
      <p class="rationale">${esc(d.rationale)}</p>`
    : `<div class="metrics"><span class="muted">The Streaming Agent is pulling live context from Lightning Tables for this flight.</span></div>`;
  const acted = Boolean(c.action);
  const trace = d?.requestId ? `<button class="btn small ghost" data-trace="${esc(d.requestId)}">Agent trace</button>` : '';
  const source = d ? `<span class="agent-tag">${d.simulated ? 'simulated agent' : 'hold_or_go_agent'}${d.latencyMs ? ` · ${(d.latencyMs / 1000).toFixed(1)} s` : ''}${d.decidedAt ? ` · ${hhmm(d.decidedAt)}` : ''}</span>` : '';
  const stale = c.decisionStale ? `<span class="tag hold" title="The agent saw ${d.paxAtRiskSeen} pax; ${c.paxAtRisk} now at risk">re-assessing</span>` : '';
  return `<article class="card ${kind}">
    <div class="card-head">
      <div class="flight">${esc(flightNo(c.outboundFlightId))}<span class="arrow">SFO →</span>${esc(c.destination)} <span class="tag">${esc(String(c.status).toLowerCase())}</span></div>
      <div class="when">STD ${hhmm(c.std)} · ${when}<br><span class="num">${c.paxAtRisk} connecting pax at risk</span></div>
    </div>
    <div class="banks">${c.banks.map((x) => bankRow(x, policy, b.maxHoldMinutes)).join('')}</div>
    <div class="decision">${verdict}<div>${metrics}<div class="guard">${guardLine(c)} ${source} ${stale}</div></div></div>
    <div class="actions">${trace}
      <button class="btn small ghost" data-override="${esc(c.outboundFlightId)}" ${!d || acted ? 'disabled' : ''}>Override</button>
      <button class="btn small primary" data-approve="${esc(c.outboundFlightId)}" ${!d || acted ? 'disabled' : ''}>${kind === 'hold' ? 'Approve hold' : 'Approve plan'}</button>
    </div>
  </article>`;
}

function renderQueue(s) {
  const pipe = s.status?.pipeline || {};
  const banner = $('pipelineBanner');
  if (s.mode === 'live' && pipe.hold_decisions === false) {
    banner.hidden = false;
    banner.innerHTML = 'The <b>hold_or_go_agent</b> pipeline is not deployed yet (no <span class="mono">hold_decisions</span> Lightning Table). Showing at-risk banks and the cost-model baseline. Run <span class="mono">npm run deploy</span>.';
  } else banner.hidden = true;
  const cands = s.candidates || [];
  $('queueNote').textContent = `${cands.length} outbound flights with connecting passengers at risk`;
  $('queue').innerHTML = cands.length
    ? cands.slice(0, 30).map((c) => card(c, s.policy)).join('')
    : '<div class="empty">No connections at risk right now. The agent is watching every inbound ETA.</div>';
}

function renderHotels(hotels, k) {
  $('hotels').innerHTML = hotels
    .map((h) => {
      const pct = Math.min(100, (h.available / 160) * 100);
      const cls = h.available === 0 ? 'out' : h.available < 40 ? 'low' : '';
      return `<div class="hotel"><div class="hotel-row"><span>${esc(h.name)}</span><span class="num">${h.available === 0 ? '<span class="tag bad">sold out</span>' : `<b>${h.available}</b> rooms`} · $${Math.round(h.rate)}</span></div><div class="meter ${cls}"><span style="width:${pct}%"></span></div></div>`;
    })
    .join('') || '<div class="muted">No hotel inventory</div>';
}

function renderActivity(items) {
  $('activity').innerHTML = items
    .map((a) => `<li><span class="t">${hhmm(a.ts)}</span><span class="k-${esc(a.kind)}">${esc(a.text)}</span></li>`)
    .join('') || '<li class="muted">Waiting for events…</li>';
}

// --- actions --------------------------------------------------------------------------
document.addEventListener('click', async (e) => {
  const t = e.target.closest('button');
  if (!t) return;
  if (t.dataset.trace) return openTrace(t.dataset.trace);
  const approve = t.dataset.approve;
  const override = t.dataset.override;
  if (!approve && !override) return;
  const flight = approve || override;
  const c = state?.candidates?.find((x) => x.outboundFlightId === flight);
  if (approve && c?.guardrail?.verdict === 'REVIEW' && !confirm(`The agent and the cost model disagree:\n${c.guardrail.reasons.join('\n')}\n\nApprove the agent's decision anyway?`)) return;
  let note = '';
  if (override) {
    note = prompt(`Why override the agent for ${flightNo(flight)}?`, '') ?? null;
    if (note === null) return;
  }
  t.disabled = true;
  await fetch('/api/action', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ flight, action: approve ? 'APPROVE' : 'OVERRIDE', note }) });
  refresh();
});

$('disrupt').addEventListener('click', async () => {
  $('disrupt').disabled = true;
  await fetch('/api/sim/disrupt', { method: 'POST' });
  setTimeout(() => ($('disrupt').disabled = false), 3000);
  refresh();
});
$('speed').addEventListener('change', (e) =>
  fetch('/api/sim/speed', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ speed: Number(e.target.value) }) }),
);

async function openTrace(requestId) {
  $('traceId').textContent = requestId;
  $('traceSteps').innerHTML = '<li class="muted">Loading…</li>';
  $('traceDialog').showModal();
  const res = await fetch(`/api/trace?request_id=${encodeURIComponent(requestId)}`);
  const { events = [] } = await res.json();
  $('traceSteps').innerHTML = events.length
    ? events
        .map((ev) => {
          let data = ev.data;
          try {
            data = JSON.stringify(JSON.parse(ev.data), null, 2);
          } catch {}
          return `<li><div class="type ${esc(ev.type)}">${esc(ev.iteration)} · ${esc(ev.type)}</div><pre>${esc(data)}</pre></li>`;
        })
        .join('')
    : '<li class="muted">No events for this request in agent_events yet.</li>';
}
$('traceClose').addEventListener('click', () => $('traceDialog').close());

// --- passenger lookup (Lightning point lookup) -----------------------------------------
function passengerMessage(p, d, outcome) {
  if (outcome?.message) return { text: outcome.message, kind: outcome.outcome };
  if (!p) return null;
  const need = 30 - Number(p.connection_minutes);
  if (p.risk !== 'HIGH') return { text: `Your connection to ${flightNo(p.connecting_flight_id)} looks fine (${p.connection_minutes} min).`, kind: 'OK' };
  if (need <= 0) return { text: `Your connection to ${flightNo(p.connecting_flight_id)} is tight. An agent will meet you at the aircraft door and take you to your gate.`, kind: 'PROTECTED_WITH_ASSIST' };
  if (!d) return { text: 'We are reviewing your connection now. You will hear from us before you land.', kind: 'PENDING' };
  if (d.decision === 'HOLD' && need <= Number(d.hold_minutes)) return { text: d.passenger_message_protected, kind: 'PROTECTED_BY_HOLD' };
  return { text: d.passenger_message_reaccommodated, kind: 'REACCOMMODATE' };
}

$('paxForm').addEventListener('submit', async (e) => {
  e.preventDefault();
  const id = $('paxId').value.trim();
  if (!id) return;
  const t0 = performance.now();
  $('paxResult').innerHTML = '<div class="muted">Looking up…</div>';
  const r = await (await fetch(`/api/passenger?id=${encodeURIComponent(id)}`)).json();
  const ms = Math.round(performance.now() - t0);
  const p = r.passenger;
  if (!p) {
    $('paxResult').innerHTML = `<div class="pax-card muted">No passenger ${esc(id)} in passenger_state.</div>`;
    return;
  }
  const m = passengerMessage(p, r.decision, r.outcome);
  $('paxResult').innerHTML = `<div class="pax-card">
    <div><b>${esc(p.key)}</b> · ${esc(flightNo(p.inbound_flight_id))} → ${esc(flightNo(p.connecting_flight_id))} (${esc(p.final_destination)})</div>
    <div class="muted small">connection ${esc(p.connection_minutes)} min · risk ${esc(p.risk)} · seat ${esc(p.connecting_seat || '–')} · ${ms} ms round trip</div>
    ${m ? `<div class="sms ${m.kind === 'REACCOMMODATE' || m.kind === 'PENDING' ? 'warn' : ''}">${esc(m.text)}</div>` : ''}
  </div>`;
});

async function loadSamples() {
  const r = await (await fetch('/api/passenger')).json();
  $('paxSamples').innerHTML = (r.samples || []).map((id) => `<button class="chip" type="button" data-pax="${esc(id)}">${esc(id)}</button>`).join('');
}
$('paxSamples').addEventListener('click', (e) => {
  const id = e.target.dataset?.pax;
  if (!id) return;
  $('paxId').value = id;
  $('paxForm').requestSubmit();
});

refresh();
setInterval(refresh, 2000);
setTimeout(loadSamples, 1500);
setInterval(loadSamples, 30000);
