import { AIRPORTS, HUBS, bearingDeg, distanceNm, hubProfile, passengerOutcome, POLICY } from '/shared/hub.mjs';

// The static build (Vercel) has no server: it marks index.html with the hub to show and runs the
// simulator in the browser behind the same /api/* calls. With a server, every call names the hub
// (?hub=DPS) and the server runs a simulator per hub. The airport switcher, or `?hub=` in the page
// URL, picks the hub; live mode always shows the one hub the Confluent pipeline computes.
const STATIC_HUB = document.querySelector('meta[name="cg-static-hub"]')?.content;
const askedHub = String(new URLSearchParams(location.search).get('hub') || '').toUpperCase();
// null on a server page without ?hub= until the server reports the hub it runs by default.
let pickedHub = HUBS[askedHub] ? askedHub : STATIC_HUB || null;
const createLocalApi = STATIC_HUB ? (await import('/local-api.js')).createLocalApi : null;
const serverApi = (input, init) => {
  const url = new URL(input, location.origin);
  if (pickedHub) url.searchParams.set('hub', pickedHub);
  return fetch(url, init);
};
let api = createLocalApi ? createLocalApi(pickedHub) : serverApi;

const $ = (id) => document.getElementById(id);
const esc = (v) =>
  String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
const flightNo = (id) => String(id || '').split('-')[0];
// The hub the server runs (CGK, SFO, ...): radar spokes, labels and the local clock follow it.
let HUB = hubProfile(pickedHub || 'CGK');
let hubShown = false;
const local = (ms) => new Date(ms + HUB.tz.offsetMin * 60000).toISOString();
const hhmm = (v) => {
  if (!v) return '–';
  const s = String(v);
  const d = /\dT\d/.test(s) || s.endsWith('Z') ? new Date(s) : new Date(`${s.slice(0, 19).replace(' ', 'T')}Z`);
  return Number.isNaN(d.getTime()) ? s.slice(11, 16) : local(d.getTime()).slice(11, 16);
};
const money = (n) => (n == null ? '–' : `$${Math.round(n).toLocaleString('en-US')}`);
const signed = (n) => (n > 0 ? `+${n}` : `${n}`);

// Sticky columns sit right under the header, whatever height it wraps to at this width. The queue
// panel's height keeps its heading in view at every scroll position: on wide screens it fills the
// window below its own top; on medium screens it sticks under the header and stops short of the
// footer, which would otherwise push it up under the header at the end of the page.
const topBar = document.querySelector('.top');
const WIDE = matchMedia('(min-width: 1280px)');
const STACKED = matchMedia('(max-width: 760px)');
function fitLayout() {
  const root = document.documentElement.style;
  const sticky = topBar.offsetHeight + 10;
  root.setProperty('--sticky-top', `${sticky}px`);
  if (STACKED.matches) return root.removeProperty('--queue-max');
  const grid = document.querySelector('.grid').getBoundingClientRect();
  const gridTop = grid.top + scrollY + parseFloat(getComputedStyle(document.querySelector('.grid')).paddingTop);
  const belowGrid = document.documentElement.scrollHeight - (grid.bottom + scrollY);
  const max = WIDE.matches ? innerHeight - gridTop - 16 : innerHeight - sticky - belowGrid - 8;
  root.setProperty('--queue-max', `${Math.max(420, Math.floor(max))}px`);
}
const layoutObserver = new ResizeObserver(fitLayout);
layoutObserver.observe(topBar);
layoutObserver.observe(document.getElementById('kpis'));
addEventListener('resize', fitLayout);

let state = null;
let inflight = false;
// Bumped on every hub switch: answers that were in flight for the previous hub are dropped.
let generation = 0;

async function refresh() {
  if (inflight) return;
  inflight = true;
  const gen = generation;
  try {
    const q = whatIfQuery();
    const [res, auditRes] = await Promise.all([api(`/api/state${q}`), api('/api/audit')]);
    const s = await res.json();
    const a = auditRes.ok ? await auditRes.json() : { entries: [] };
    if (gen !== generation) return;
    state = s;
    render(state);
    renderAudit(a.entries || []);
  } catch (e) {
    $('mode').textContent = 'server unreachable';
    $('mode').className = 'badge';
  } finally {
    inflight = false;
  }
}

function render(s) {
  useHub(s.hub);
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
  const browser = s.transport === 'browser';
  $('mode').textContent = live ? 'Live' : 'Simulation';
  // The data source stays one hover away.
  $('mode').title = live
    ? `Lightning Tables via ${s.transport === 'mcp' ? 'Real-Time Context Engine' : 'Query API'}`
    : browser
      ? 'The hub simulator runs in your browser: no server and no Confluent credentials'
      : 'No Confluent credentials configured: the server runs the hub simulator';
  $('clock').textContent = `${local(Date.parse(s.now)).slice(11, 19)} ${HUB.tz.label}`;
  $('mClock').textContent = `${local(Date.parse(s.now)).slice(11, 16)} ${HUB.tz.label}`;
  const st = s.status || {};
  const age = st.lastRefresh ? Math.max(0, Math.round((Date.now() - Date.parse(st.lastRefresh)) / 1000)) : null;
  const errs = Object.keys(st.errors || {});
  // Live mode says how fresh the Lightning Tables are; the simulator just shows a blinking "live"
  // while it runs (the badge beside it still says Simulation).
  $('fresh').textContent = live
    ? `${age != null ? `refreshed ${age}s ago` : 'loading…'}${errs.length ? ` · ⚠ ${errs.join(', ')}` : ''}`
    : 'live';
  $('fresh').classList.toggle('pulse', !live);
  $('fresh').title = live ? '' : `Simulated hub ${browser ? 'running in your browser' : 'on the server, no Confluent credentials'}, updating live`;
  $('simControls').hidden = live;
  // Live mode reads one hub's tables: the switcher shows it but cannot change it.
  $('hubSelect').disabled = live;
  $('hubSelect').title = live ? 'Live mode shows the hub the Confluent pipeline computes' : 'Switch airport hub';
}

function kpi(label, value, hint = '', cls = '') {
  return `<div class="kpi ${cls}"><div class="label">${esc(label)}</div><div class="value">${value}</div><div class="hint">${hint}</div></div>`;
}

function renderKpis(s) {
  const k = s.kpis || {};
  $('kpis').innerHTML = [
    kpi('Connecting pax at risk', k.paxAtRisk ?? 0, `on ${k.outboundAtRisk ?? 0} outbound flights`, k.paxAtRisk ? 'alert' : ''),
    kpi('Arrivals holding', k.flightsHolding ?? 0, 'from flight_telemetry', k.flightsHolding ? 'alert' : ''),
    kpi('Agent decisions', k.decisions ?? 0, `${k.holds ?? 0} hold · ${k.departs ?? 0} go${k.medianDecisionLatencyMs ? ` · p50 ${(k.medianDecisionLatencyMs / 1000).toFixed(1)} s` : ''}${k.needsReview ? ` · <span class="tag hold">${k.needsReview} to review</span>` : ''}`),
    kpi('Pax protected', k.paxProtected ?? 0, `${k.paxToReaccommodate ?? 0} rebooked before landing`, 'good'),
    kpi('Net cost avoided', money(k.netBenefit ?? 0), 'vs letting them misconnect', 'good'),
    kpi('Hotel rooms left', k.hotelRoomsAvailable ?? 0, `${k.roomsToBlock ?? 0} to block for rebooked pax`),
  ].join('');
}

const R = 185;
// Radial scale per hub (see HUBS[...].radar): log1p(nm / k), clamped at maxNm.
const rScale = (nm) => {
  const { maxNm, k } = HUB.radar;
  return (R * Math.log1p(Math.min(nm, maxNm) / k)) / Math.log1p(maxNm / k);
};
const xy = (bearing, nm) => [rScale(nm) * Math.sin((bearing * Math.PI) / 180), -rScale(nm) * Math.cos((bearing * Math.PI) / 180)];
const project = (pos) => xy(bearingDeg(AIRPORTS[HUB.code], pos), distanceNm(AIRPORTS[HUB.code], pos));

function radarBase() {
  const hub = AIRPORTS[HUB.code];
  const spokes = Object.keys(HUB.spokes).map((code) => ({ code, d: distanceNm(hub, AIRPORTS[code]), xy: project(AIRPORTS[code]) }));
  const rings = (HUB.land || []).map((ring) => ring.map(project));
  // View: the full scope, or (fit) the box around the land and airports inside the scope.
  let view = [-200, -200, 400, 400];
  if (HUB.radar.fit) {
    const pts = [[0, 0], ...spokes.map((s) => s.xy), ...rings.flat()].filter(([x, y]) => Math.hypot(x, y) <= R);
    const xs = pts.map((p) => p[0]);
    const ys = pts.map((p) => p[1]);
    const pad = 16;
    view = [Math.min(...xs) - pad, Math.min(...ys) - pad, Math.max(...xs) - Math.min(...xs) + 2 * pad, Math.max(...ys) - Math.min(...ys) + 2 * pad];
  }
  const inView = ([x, y], m = 6) => x > view[0] + m && x < view[0] + view[2] - m && y > view[1] + m && y < view[1] + view[3] - m;
  let g = `<defs><clipPath id="scope"><circle r="${R + 2}"/></clipPath></defs>`;
  // Coastlines first, so rings, airports and aircraft draw on top.
  const land = rings.map((ring) => `M${ring.map((p) => p.map((v) => v.toFixed(1)).join(',')).join('L')}Z`).join('');
  if (land) g += `<path class="land" clip-path="url(#scope)" d="${land}"/>`;
  for (const nm of HUB.radar.rings) {
    const r = rScale(nm);
    g += `<circle class="ring" r="${r.toFixed(1)}"/>`;
    // Ring label in open water: south-west first (open ocean at SFO and CGK), else the next visible spot.
    for (const deg of [225, 205, 245, 185, 265, 160]) {
      const a = (deg * Math.PI) / 180;
      const at = [r * Math.sin(a), -r * Math.cos(a)];
      // The label runs ~40 units left of its anchor (text-anchor end): keep all of it in view.
      if (!inView(at, 14) || at[0] - 42 < view[0]) continue;
      g += `<text class="ring-label" x="${(at[0] - 2).toFixed(1)}" y="${(at[1] + 9).toFixed(1)}" text-anchor="end">${nm} nm</text>`;
      break;
    }
  }
  // Spoke airports: a dot at the airport, the code above it, nudged down when two labels collide.
  const placed = [];
  for (const s of spokes.sort((a, b) => a.d - b.d)) {
    const [x, y] = s.xy;
    let ly = y - 5;
    while (placed.some(([px, py]) => Math.abs(px - x) < 20 && Math.abs(py - ly) < 10)) ly += 10;
    placed.push([x, ly]);
    g += `<circle class="airport" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="1.8"/><text class="spoke" x="${x.toFixed(1)}" y="${ly.toFixed(1)}" text-anchor="middle">${s.code}</text>`;
  }
  g += `<circle class="hub" r="4"/><text class="spoke hub-label" y="14" text-anchor="middle">${HUB.code}</text>`;
  return { svg: g, viewBox: view.map((v) => v.toFixed(1)).join(' '), aspect: `${view[2].toFixed(1)} / ${view[3].toFixed(1)}` };
}
let RADAR_BASE = radarBase();
const applyRadarView = () => {
  $('radar').setAttribute('viewBox', RADAR_BASE.viewBox);
  $('radar').style.aspectRatio = RADAR_BASE.aspect;
};

/** Switch radar, titles and clock to the hub the server reports. */
function useHub(code) {
  if (!code || (hubShown && code === HUB.code)) return;
  hubShown = true;
  HUB = hubProfile(code);
  RADAR_BASE = radarBase();
  applyRadarView();
  document.title = `Connection Guardian · ${HUB.code} Hold-or-Go`;
  $('hubSelect').value = HUB.code;
  $('radar').setAttribute('aria-label', `Flights around ${HUB.code}`);
}

// --- airport switcher ------------------------------------------------------------------
$('hubSelect').innerHTML = Object.values(HUBS)
  .map((h) => `<option value="${esc(h.code)}">${esc(h.code)} · ${esc(h.city)}</option>`)
  .join('');
$('hubSelect').value = HUB.code;
$('hubSelect').addEventListener('change', (e) => switchHub(e.target.value));

async function switchHub(code) {
  if (!HUBS[code] || code === HUB.code) return;
  generation++;
  pickedHub = code;
  const url = new URL(location.href);
  url.searchParams.set('hub', code);
  history.replaceState(null, '', url);
  if (createLocalApi) {
    api.stop?.();
    api = createLocalApi(code);
  }
  // The new hub starts from a clean view: its own flights, the most urgent card open, no lookup.
  state = null;
  queueView.open.clear();
  queueView.seeded = false;
  queueView.filter = 'all';
  $('paxId').value = '';
  $('paxResult').innerHTML = '';
  $('paxSamples').innerHTML = '';
  useHub(code);
  renderRadar([]); // drop the previous hub's aircraft right away
  inflight = false;
  // Keep the controller's chosen speed on the new hub.
  const speed = Number($('speed').value);
  if (speed > 1) await api('/api/sim/speed', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ speed }) });
  await refresh();
  loadSamples();
}

function renderRadar(radar) {
  let planes = '';
  const holding = [];
  // Holding aircraft stack up near the same fix: place each label where it overlaps no other.
  const placed = [];
  const labelAt = (x, y, text) => {
    const w = text.length * 6.2;
    const h = 10;
    for (const [dx, dy] of [[7, -6], [7, 13], [-7 - w, -6], [-7 - w, 13], [7, 24], [-7 - w, 24]]) {
      const box = [x + dx, y + dy - h, w, h];
      if (!placed.some((p) => box[0] < p[0] + p[2] && p[0] < box[0] + box[2] && box[1] < p[1] + p[3] && p[1] < box[1] + box[3])) {
        placed.push(box);
        return [x + dx, y + dy];
      }
    }
    return [x + 7, y - 6];
  };
  for (const f of radar) {
    const [x, y] = xy(f.bearingFromHub, f.distanceFromHubNm);
    const cls = f.stage === 'HOLDING' ? 'hold' : f.inbound ? 'in' : 'out';
    const title = `${f.flight} ${f.origin || ''}→${f.destination || ''} · ${f.stage} · ${f.distanceFromHubNm} nm from ${HUB.code}${f.holdEndsAt ? ` · hold ends ${hhmm(f.holdEndsAt)}` : ''}`;
    if (cls === 'hold') {
      holding.push(f);
      planes += `<circle class="hold-ring" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="6"/>`;
      const [lx, ly] = labelAt(x, y, String(f.flight));
      planes += `<text class="plane-label" x="${lx.toFixed(1)}" y="${ly.toFixed(1)}">${esc(f.flight)}</text>`;
    }
    planes += `<circle class="plane ${cls}" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${cls === 'hold' ? 4 : 3}"><title>${esc(title)}</title></circle>`;
  }
  $('radar').innerHTML = RADAR_BASE.svg + planes;
  $('radarNote').textContent = `${radar.length} airborne · flight_telemetry`;
  $('holdingList').innerHTML = holding
    .sort((a, b) => String(a.holdEndsAt).localeCompare(String(b.holdEndsAt)))
    .map((f) => `<div class="holding-item"><span><b>${esc(f.flight)}</b> from ${esc(f.origin || '?')} · ${f.distanceFromHubNm} nm out</span><span>holding until <b>${hhmm(f.holdEndsAt)}</b></span></div>`)
    .join('');
}

function bankRow(b, policy, maxHold) {
  const need = b.holdNeededMin;
  const cls = need <= 0 ? 'ok' : need <= maxHold ? 'hold' : 'bad';
  // Gauge: the needed hold on a scale of twice the cap, amber up to the cap, red beyond it.
  const scale = Math.max(60, maxHold * 2);
  const pct = (m) => Math.min(100, (Math.max(0, m) / scale) * 100);
  const within = need <= 0 ? 0 : pct(Math.min(need, maxHold));
  const over = need > maxHold ? Math.min(100 - within, pct(need - maxHold)) : 0;
  const gauge = `<div class="gauge" title="needs ${Math.max(0, need)} min · hold cap ${maxHold} min">
      ${need <= 0 ? '<span class="fill ok"></span>' : `<span class="fill hold${over ? ' capped' : ''}" style="width:${within.toFixed(1)}%"></span>`}
      ${over ? `<span class="fill over" style="left:${within.toFixed(1)}%;width:${over.toFixed(1)}%"></span>` : ''}
      <i class="cap" style="left:${pct(maxHold).toFixed(1)}%"></i>
    </div>`;
  const needText = need <= 0 ? 'escort only' : `needs ${need} min hold`;
  const stage = b.inboundStage === 'HOLDING' ? `<span class="tag hold">holding → ${hhmm(b.holdEndsAt)}</span>` : b.inboundStage ? `<span class="tag">${esc(String(b.inboundStage).toLowerCase())}</span>` : '';
  return `<div class="bank">
    <span class="in-id">${esc(flightNo(b.inboundFlightId))} <span class="muted">${esc(b.origin || '')}</span></span>
    <span class="bank-info"><span class="num"><b>${b.pax}</b> pax · conn ${signed(b.connectionMin)} min</span><span class="tag ${cls}">${needText}</span>${stage}</span>
    <span class="eta muted small num">ETA ${hhmm(b.inboundEta)}</span>
    ${gauge}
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

// Net benefit of each hold length the cost model considered: bar height is the size of the
// gain (green) or loss (red), the chosen hold outlined, partial (sprint) holds striped.
function optionsChart(b) {
  const opts = (b.options || []).filter((o) => o.holdMinutes > 0);
  if (!opts.length) return '';
  const max = Math.max(1, ...opts.map((o) => Math.abs(o.net)));
  const bars = opts
    .map((o) => {
      const h = Math.max(2, (Math.abs(o.net) / max) * 28);
      const chosen = b.decision === 'HOLD' && o.holdMinutes === b.holdMinutes;
      const cls = `${o.net >= 0 ? 'pos' : 'neg'}${o.partial ? ' partial' : ''}${chosen ? ' chosen' : ''}`;
      const bd = o.holdCostBreakdown || {};
      const tip = `${o.holdMinutes} min${o.partial ? ` (partial: ${o.paxSprinting} pax sprint)` : ''} · protects ${o.paxProtected} · hold cost ${money(o.holdCost)}${bd.knockOn ? ` incl. knock-on ${money(bd.knockOn)}` : ''}${bd.crew ? ` + crew swap ${money(bd.crew)}` : ''} · net ${money(o.net)}`;
      return `<span class="opt" title="${esc(tip)}"><span class="bar ${cls}" style="height:${h.toFixed(0)}px"></span><span class="lbl">${o.holdMinutes}′</span></span>`;
    })
    .join('');
  return `<div class="options"><span class="muted small">net by hold length</span><div class="opt-bars">${bars}</div></div>`;
}

function costNotes(c) {
  const b = c.baseline || {};
  const notes = [];
  if (b.partialHold) notes.push(`<span class="tag hold" title="A short hold plus a fast-track escort: about half of the ${b.paxSprinting} sprinting passengers make it">partial hold · ${b.paxSprinting} sprint</span>`);
  const bd = b.holdCostBreakdown || {};
  if (bd.knockOn) notes.push(`<span class="tag" title="Hold minutes beyond the ${c.turnBufferMin} min turnaround buffer delay the next rotation">knock-on ${money(bd.knockOn)}</span>`);
  if (bd.crew) notes.push('<span class="tag bad" title="The hold runs past the crew\'s duty slack">crew swap</span>');
  if (c.turnBufferMin != null) notes.push(`<span class="muted small">turn buffer ${c.turnBufferMin} min</span>`);
  return notes.length ? `<div class="cost-notes">${notes.join(' ')}</div>` : '';
}

const kindOf = (c) => (!c.decision ? 'pending' : String(c.decision.decision).toUpperCase() === 'HOLD' ? 'hold' : 'go');

// Decision queue view: which filter is on and which cards are open. Kept across the 2 s re-renders.
const queueView = { filter: 'all', open: new Set(), seeded: false, showAll: false };
// Phones list the most urgent flights first and the rest on request, so hotels, lookup and
// activity are not 25 cards away.
const PHONE = matchMedia('(max-width: 760px)');
const PHONE_CARDS = 6;
const FILTERS = [
  ['all', 'All', () => true],
  ['hold', 'Hold', (c) => kindOf(c) === 'hold'],
  ['go', 'Go', (c) => kindOf(c) === 'go'],
  ['review', 'Review', (c) => c.guardrail?.verdict === 'REVIEW' || kindOf(c) === 'pending'],
];

function card(c, policy) {
  const d = c.decision;
  const b = c.baseline;
  const kind = kindOf(c);
  const mins = c.minutesToDeparture;
  const when = mins == null ? '' : mins >= 0 ? `departs in <b>${mins} min</b>` : `<b>${-mins} min</b> past STD`;
  const pill = !d
    ? '<span class="pill pending">DECIDING…</span>'
    : kind === 'hold'
      ? `<span class="pill hold">HOLD ${d.holdMinutes} MIN</span>`
      : '<span class="pill go"><span class="long">DEPART ON TIME</span><span class="short">GO</span></span>';
  const g = c.guardrail?.verdict;
  const flag =
    g === 'APPLIED' ? '<span class="tag ok">✓ approved</span>'
    : g === 'OVERRIDDEN' ? '<span class="tag hold">overridden</span>'
    : g === 'REVIEW' ? '<span class="tag hold">⚠ review</span>'
    : c.decisionStale ? '<span class="tag hold">re-assessing</span>'
    : '';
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
  const id = c.outboundFlightId;
  return `<details class="card ${kind}" data-card="${esc(id)}"${queueView.open.has(id) ? ' open' : ''}>
    <summary class="card-sum">
      <span class="chev" aria-hidden="true"></span>
      <span class="flight"><span class="nowrap">${esc(flightNo(id))} <span class="arrow">${esc(HUB.code)} →</span> ${esc(c.destination)}</span> <span class="tag status-tag">${esc(String(c.status).toLowerCase())}</span>${flag}</span>
      ${pill}
      <span class="sum-line"><span class="sum-status">${esc(String(c.status).toLowerCase())} · </span><span class="nowrap">STD ${hhmm(c.std)}</span> · <span class="nowrap">${when}</span> · <span class="nowrap"><b>${c.paxAtRisk}</b> pax at risk</span> · <span class="nowrap">${c.banks.length} inbound</span>${d ? ` · <span class="nowrap">net <b>${money(d.netBenefit)}</b></span>` : ''}</span>
    </summary>
    <div class="card-body">
      <div class="banks">${c.banks.map((x) => bankRow(x, policy, b.maxHoldMinutes)).join('')}</div>
      <div class="decision">${verdict}<div>${metrics}<div class="guard">${guardLine(c)} ${source} ${stale}</div></div></div>
      <div class="model-row">${optionsChart(b)}${costNotes(c)}</div>
      <div class="actions">${trace}
        <button class="btn small ghost" data-override="${esc(id)}" ${!d || acted ? 'disabled' : ''}>Override</button>
        <button class="btn small primary" data-approve="${esc(id)}" ${!d || acted ? 'disabled' : ''}>${kind === 'hold' ? 'Approve hold' : 'Approve plan'}</button>
      </div>
    </div>
  </details>`;
}

function renderQueue(s) {
  const pipe = s.status?.pipeline || {};
  const banner = $('pipelineBanner');
  if (s.mode === 'live' && pipe.hold_decisions === false) {
    banner.hidden = false;
    banner.innerHTML = 'The <b>hold_or_go_agent</b> pipeline is not deployed yet (no <span class="mono">hold_decisions</span> Lightning Table). Showing at-risk banks and the cost-model baseline. Run <span class="mono">npm run deploy</span>.';
  } else banner.hidden = true;
  const wb = $('whatIfBanner');
  wb.hidden = !s.whatIf;
  if (s.whatIf) wb.innerHTML = `What-if active: the cost model uses ${esc(whatIfSummary())}. <button type="button" class="btn small ghost" data-whatif-reset="1">Reset</button>`;
  const cands = s.candidates || [];
  $('queueNote').textContent = `${cands.length} outbound flights at risk · soonest first`;
  $('mNavQueue').textContent = cands.length || '';
  // Amber dot on the phone's Queue chip while decisions wait for review.
  document.querySelector('[data-sec="queuePanel"]').classList.toggle('alert', cands.some((c) => c.guardrail?.verdict === 'REVIEW'));
  $('queueFilters').innerHTML = FILTERS.map(
    ([key, label, match]) =>
      `<button type="button" class="seg${queueView.filter === key ? ' on' : ''}" data-filter="${key}" aria-pressed="${queueView.filter === key}">${label} <span class="n">${cands.filter(match).length}</span></button>`,
  ).join('');
  const shown = cands.filter(FILTERS.find(([key]) => key === queueView.filter)[2]).slice(0, 30);
  // Open the most urgent card the first time there is one; after that the controller decides.
  if (!queueView.seeded && shown.length) {
    queueView.open.add(shown[0].outboundFlightId);
    queueView.seeded = true;
  }
  const allOpen = shown.length > 0 && shown.every((c) => queueView.open.has(c.outboundFlightId));
  $('expandAll').textContent = allOpen ? 'Collapse all' : 'Expand all';
  $('expandAll').disabled = !shown.length;
  const listed = PHONE.matches && !queueView.showAll ? shown.slice(0, PHONE_CARDS) : shown;
  const more = shown.length - listed.length;
  $('queue').innerHTML = shown.length
    ? listed.map((c) => card(c, s.policy)).join('') +
      (more > 0 ? `<button type="button" class="btn ghost more" data-more="1">Show ${more} more flight${more > 1 ? 's' : ''}</button>` : '')
    : `<div class="empty">${cands.length ? 'No flights in this view.' : 'No connections at risk right now. The agent is watching every inbound ETA.'}</div>`;
}

PHONE.addEventListener('change', () => state && renderQueue(state));

// <details> toggles do not bubble: listen in the capture phase.
document.addEventListener(
  'toggle',
  (e) => {
    const id = e.target?.dataset?.card;
    if (!id) return;
    if (e.target.open) queueView.open.add(id);
    else queueView.open.delete(id);
    if (state) $('expandAll').textContent = [...document.querySelectorAll('#queue details')].every((x) => x.open) ? 'Collapse all' : 'Expand all';
  },
  true,
);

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
  if (t.dataset.whatifReset) return resetWhatIf();
  if (t.dataset.filter) {
    queueView.filter = t.dataset.filter;
    if (state) renderQueue(state);
    $('queue').scrollTop = 0;
    return;
  }
  if (t.dataset.more) {
    queueView.showAll = true;
    if (state) renderQueue(state);
    return;
  }
  if (t.id === 'expandAll') {
    const cards = [...document.querySelectorAll('#queue details')];
    const open = !cards.every((x) => x.open);
    for (const x of cards) x.open = open; // each fires a toggle event, which updates queueView.open
    return;
  }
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
  await api('/api/action', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ flight, action: approve ? 'APPROVE' : 'OVERRIDE', note, whatIf: Object.keys(whatIf).length ? whatIf : null }) });
  refresh();
});

$('disrupt').addEventListener('click', async () => {
  $('disrupt').disabled = true;
  await api('/api/sim/disrupt', { method: 'POST' });
  setTimeout(() => ($('disrupt').disabled = false), 3000);
  refresh();
});
$('speed').addEventListener('change', (e) =>
  api('/api/sim/speed', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ speed: Number(e.target.value) }) }),
);

async function openTrace(requestId) {
  $('traceId').textContent = requestId;
  $('traceSteps').innerHTML = '<li class="muted">Loading…</li>';
  $('traceDialog').showModal();
  const res = await api(`/api/trace?request_id=${encodeURIComponent(requestId)}`);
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
  if (p.risk !== 'HIGH') return { text: `Your connection to ${flightNo(p.connecting_flight_id)} looks fine (${p.connection_minutes} min).`, kind: 'OK' };
  // The agent decides with the default policy, so passengers are told what that policy means
  // whatever the controller's what-if.
  const policy = state?.defaultPolicy || POLICY;
  const kind = passengerOutcome(policy.minConnectMinutes - Number(p.connection_minutes), d, policy);
  const flight = flightNo(p.connecting_flight_id);
  if (kind === 'PROTECTED_WITH_ASSIST') return { text: `Your connection to ${flight} is tight. An agent will meet you at the aircraft door and take you to your gate.`, kind };
  if (kind === 'PENDING') return { text: 'We are reviewing your connection now. You will hear from us before you land.', kind };
  if (kind === 'PROTECTED_BY_HOLD') return { text: d.passenger_message_protected, kind };
  if (kind === 'FAST_TRACK') {
    const alt = d.alternative_flight_id ? flightNo(d.alternative_flight_id) : 'the next flight';
    return { text: `${flight} is being held ${d.hold_minutes} min, but your connection is still very tight. A fast-track agent will meet you at the aircraft door. If you miss it, a seat on ${alt} is kept for you.`, kind };
  }
  return { text: d.passenger_message_reaccommodated, kind };
}

$('paxForm').addEventListener('submit', async (e) => {
  e.preventDefault();
  const id = $('paxId').value.trim();
  if (!id) return;
  const t0 = performance.now();
  $('paxResult').innerHTML = '<div class="muted">Looking up…</div>';
  const r = await (await api(`/api/passenger?id=${encodeURIComponent(id)}`)).json();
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
    ${m ? `<div class="sms ${['REACCOMMODATE', 'PENDING', 'FAST_TRACK'].includes(m.kind) ? 'warn' : ''}">${esc(m.text)}</div>` : ''}
  </div>`;
});

async function loadSamples() {
  const gen = generation;
  const r = await (await api('/api/passenger')).json();
  if (gen !== generation) return;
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

// --- what-if --------------------------------------------------------------------------
// Overrides of the cost model's assumptions, sent with every /api/state as ?whatif=<json>.
// Stateless on the server, so one controller's what-if never changes another's view.
const SLIDERS = [
  ['holdCostPerMinute', 'Hold cost', 50, 400, 10, (v) => `$${v}/min`],
  ['maxHoldMinutes', 'Hold cap', 10, 60, 5, (v) => `${v} min`],
  ['churnCost', 'Churn per pax', 0, 400, 10, (v) => `$${v}`],
  ['knockOnCostPerMinute', 'Knock-on', 0, 300, 10, (v) => `$${v}/min`],
  ['sprintSuccessRate', 'Sprint success', 0, 1, 0.1, (v) => `${Math.round(v * 100)}%`],
];
const whatIf = {};
let defaults = null;

function whatIfQuery() {
  return Object.keys(whatIf).length ? `?whatif=${encodeURIComponent(JSON.stringify(whatIf))}` : '';
}
function whatIfSummary() {
  return SLIDERS.filter(([k]) => k in whatIf).map(([k, label, , , , fmt]) => `${label.toLowerCase()} ${fmt(whatIf[k])}`).join(', ');
}
function buildSliders(policy) {
  defaults = policy;
  $('whatIfSliders').innerHTML = SLIDERS.map(([k, label, min, max, step, fmt]) => {
    const v = whatIf[k] ?? policy[k];
    return `<label class="slider"><span>${esc(label)}</span><input type="range" data-key="${k}" min="${min}" max="${max}" step="${step}" value="${v}" /><b data-out="${k}">${fmt(v)}</b></label>`;
  }).join('');
}
$('whatIfSliders').addEventListener('input', (e) => {
  const k = e.target.dataset.key;
  if (!k) return;
  const [, , , , , fmt] = SLIDERS.find(([key]) => key === k);
  const v = Number(e.target.value);
  if (defaults && v === defaults[k]) delete whatIf[k];
  else whatIf[k] = v;
  document.querySelector(`[data-out="${k}"]`).textContent = fmt(v);
  e.target.classList.toggle('changed', k in whatIf);
  $('whatIfReset').disabled = !Object.keys(whatIf).length;
});
$('whatIfSliders').addEventListener('change', () => refresh());
function resetWhatIf() {
  for (const k of Object.keys(whatIf)) delete whatIf[k];
  if (defaults) buildSliders(defaults);
  $('whatIfReset').disabled = true;
  refresh();
}
$('whatIfReset').addEventListener('click', resetWhatIf);
// Build the sliders from the policy the first state reports.
const sliderInit = setInterval(() => {
  if (state?.defaultPolicy || state?.policy) {
    buildSliders(state.defaultPolicy || state.policy);
    clearInterval(sliderInit);
  }
}, 200);

// --- decision audit log ---------------------------------------------------------------
let auditEntries = [];
const AUDIT_COLS = ['at', 'outbound_flight_id', 'action', 'note', 'decision', 'hold_minutes', 'model_decision', 'model_hold_minutes', 'agent_net_benefit', 'model_net_benefit', 'guardrail', 'guardrail_reasons', 'pax_at_risk', 'minutes_to_departure', 'what_if', 'request_id', 'decided_by', 'published'];

function renderAudit(entries) {
  auditEntries = entries;
  $('mNavLog').textContent = entries.length || '';
  $('auditCsv').disabled = !entries.length;
  if (!entries.length) {
    $('auditStats').textContent = 'No approvals or overrides yet.';
    $('auditList').innerHTML = '';
    return;
  }
  const approved = entries.filter((e) => e.action === 'APPROVE').length;
  const agreed = entries.filter((e) => e.guardrail === 'AGREES').length;
  const reviewedApproved = entries.filter((e) => e.action === 'APPROVE' && e.guardrail === 'REVIEW').length;
  $('auditStats').innerHTML = `<b>${entries.length}</b> decision${entries.length === 1 ? '' : 's'} · ${approved} approved · ${entries.length - approved} overridden · agent matched the cost model on <b>${Math.round((agreed / entries.length) * 100)}%</b>${reviewedApproved ? ` · ${reviewedApproved} approved despite review` : ''}`;
  $('auditList').innerHTML = entries
    .slice(0, 8)
    .map((e) => {
      const what = e.decision === 'HOLD' ? `hold ${e.hold_minutes}′` : e.decision ? 'go' : '–';
      const model = e.model_decision === 'HOLD' ? `hold ${e.model_hold_minutes}′` : e.model_decision ? 'go' : '–';
      return `<li><span class="t">${hhmm(e.at)}</span><span class="k-action">${e.action === 'APPROVE' ? '✓' : '✋'} ${esc(flightNo(e.outbound_flight_id))} · agent ${esc(what)} · model ${esc(model)}${e.note ? ` · “${esc(e.note)}”` : ''}</span></li>`;
    })
    .join('');
}

function toCsv(rows) {
  const cell = (v) => {
    if (typeof v === 'number') return Number.isFinite(v) ? String(v) : '';
    const s = v == null ? '' : String(v);
    // Text that a spreadsheet would run as a formula gets a leading quote; numbers stay numbers.
    const safe = /^[=+\-@\t\r]/.test(s) ? `'${s}` : s;
    return /[",\n\r]/.test(safe) ? `"${safe.replace(/"/g, '""')}"` : safe;
  };
  return [AUDIT_COLS.join(','), ...rows.map((r) => AUDIT_COLS.map((k) => cell(r[k])).join(','))].join('\n');
}

$('auditCsv').addEventListener('click', () => {
  const blob = new Blob([toCsv(auditEntries)], { type: 'text/csv' });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = `connection-guardian-${HUB.code}-decisions-${new Date().toISOString().slice(0, 10)}.csv`;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
});

// --- phone section bar ----------------------------------------------------------------
// Chips jump to a section (stopping below the sticky bar, see scroll-margin-top); the chip of
// the section in view is highlighted and kept visible in the bar.
const chips = [...document.querySelectorAll('#mChips a')];
$('mChips').addEventListener('click', (e) => {
  const a = e.target.closest('a[data-sec]');
  if (!a) return;
  e.preventDefault();
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  $(a.dataset.sec).scrollIntoView({ behavior: reduce ? 'auto' : 'smooth', block: 'start' });
  setActiveChip(a.dataset.sec);
});
function setActiveChip(id) {
  for (const c of chips) {
    const on = c.dataset.sec === id;
    c.classList.toggle('on', on);
    if (on) c.setAttribute('aria-current', 'true');
    else c.removeAttribute('aria-current');
  }
  const chip = chips.find((c) => c.dataset.sec === id);
  const bar = $('mChips');
  if (chip && (chip.offsetLeft < bar.scrollLeft || chip.offsetLeft + chip.offsetWidth > bar.scrollLeft + bar.clientWidth - 24)) {
    bar.scrollTo({ left: chip.offsetLeft - 12, behavior: 'smooth' });
  }
}
// The sticky section bar sits right under the sticky title row, however tall that row wraps.
const brandRow = document.querySelector('.brand');
new ResizeObserver(() => document.documentElement.style.setProperty('--m-brand-h', `${brandRow.offsetHeight}px`)).observe(brandRow);

// Back-to-top arrow: once the page is scrolled past the first screen.
function updateToTop() {
  $('toTop').hidden = !STACKED.matches || scrollY < innerHeight * 0.8;
}
addEventListener('scroll', updateToTop, { passive: true });
STACKED.addEventListener('change', updateToTop);
$('toTop').addEventListener('click', () => {
  scrollTo({ top: 0, behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
});

// The active section is the first one whose top part is on screen below the bar.
const visible = new Set();
const sectionObserver = new IntersectionObserver(
  (entries) => {
    if (!STACKED.matches) return;
    for (const en of entries) {
      if (en.isIntersecting) visible.add(en.target.id);
      else visible.delete(en.target.id);
    }
    const first = chips.map((c) => c.dataset.sec).filter((id) => visible.has(id)).sort((a, b) => $(a).getBoundingClientRect().top - $(b).getBoundingClientRect().top)[0];
    if (first) setActiveChip(first);
  },
  { rootMargin: '-110px 0px -55% 0px' },
);
for (const c of chips) sectionObserver.observe($(c.dataset.sec));
