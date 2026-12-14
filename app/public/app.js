import { AIRPORTS, HUBS, bearingDeg, distanceNm, hubProfile, passengerOutcome, POLICY, approvalBlocker, DECISION_LEAD_MIN } from '/shared/hub.mjs';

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
// Money with a proper minus sign, and a short form ($12.3k) for chart labels.
const moneySigned = (n) => (n == null ? '–' : `${n < 0 ? '−' : ''}$${Math.abs(Math.round(n)).toLocaleString('en-US')}`);
const moneyShort = (n) => {
  const a = Math.abs(n);
  const body = a >= 1000 ? `${(a / 1000).toFixed(a >= 10000 ? 0 : 1).replace(/\.0$/, '')}k` : `${Math.round(a)}`;
  return `${n < 0 ? '−' : ''}$${body}`;
};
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
  renderImpact(s.impact);
  renderHotels(s.hotels || [], s.kpis);
  renderActivity(s.activity || []);
  checkDeadlines(s);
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
  queueView.sel = null;
  alerts.fired.clear();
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
  if (c.gateChangeMin) notes.push(`<span class="tag hold" title="This flight moved to a far pier: every connecting passenger needs ${c.gateChangeMin} min more">gate change +${c.gateChangeMin} min walk</span>`);
  if (b.partialHold) notes.push(`<span class="tag hold" title="A short hold plus a fast-track escort: about half of the ${b.paxSprinting} sprinting passengers make it">partial hold · ${b.paxSprinting} sprint</span>`);
  const bd = b.holdCostBreakdown || {};
  if (bd.knockOn) notes.push(`<span class="tag" title="Hold minutes beyond the ${c.turnBufferMin} min turnaround buffer delay the next rotation">knock-on ${money(bd.knockOn)}</span>`);
  if (bd.crew) notes.push('<span class="tag bad" title="The hold runs past the crew\'s duty slack">crew swap</span>');
  if (c.turnBufferMin != null) notes.push(`<span class="muted small">turn buffer ${c.turnBufferMin} min</span>`);
  return notes.length ? `<div class="cost-notes">${notes.join(' ')}</div>` : '';
}

// Decisions waiting on the controller count down to DECISION_LEAD_MIN before departure; the chip
// turns amber inside ALERT_MIN and red once the time is up.
const ALERT_MIN = 5;
function countdown(c) {
  if (!c.needsAction || c.minutesToDeadline == null) return '';
  const m = c.minutesToDeadline;
  const cls = m <= 0 ? 'late' : m <= ALERT_MIN ? 'soon' : '';
  const text = m <= 0 ? 'decide now' : `${m} min to decide`;
  return `<span class="due ${cls}" title="Act by ${hhmm(c.deadlineAt)} ${esc(HUB.tz.label)}, ${DECISION_LEAD_MIN} min before departure"><svg viewBox="0 0 12 12" aria-hidden="true"><circle cx="6" cy="6.5" r="4.6" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M6 4v2.7l1.7 1" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>${text}</span>`;
}

const kindOf = (c) => (!c.decision ? 'pending' : String(c.decision.decision).toUpperCase() === 'HOLD' ? 'hold' : 'go');

// Decision queue view: which filter is on and which cards are open. Kept across the 2 s re-renders.
const queueView = { filter: 'all', open: new Set(), seeded: false, showAll: false, sel: null };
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
  return `<details class="card ${kind}${queueView.sel === id ? ' sel' : ''}" data-card="${esc(id)}"${queueView.open.has(id) ? ' open' : ''}>
    <summary class="card-sum">
      <span class="chev" aria-hidden="true"></span>
      <span class="flight"><span class="nowrap">${esc(flightNo(id))} <span class="arrow">${esc(HUB.code)} →</span> ${esc(c.destination)}</span> <span class="tag status-tag">${esc(String(c.status).toLowerCase())}</span>${flag}</span>
      ${pill}
      <span class="sum-line">${countdown(c)}<span class="sum-status">${esc(String(c.status).toLowerCase())} · </span><span class="nowrap">STD ${hhmm(c.std)}</span> · <span class="nowrap">${when}</span> · <span class="nowrap"><b>${c.paxAtRisk}</b> pax at risk</span> · <span class="nowrap">${c.banks.length} inbound</span>${d ? ` · <span class="nowrap">net <b>${money(d.netBenefit)}</b></span>` : ''}</span>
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
  // Amber dot on the phone's Queue chip while decisions wait for review or are about to run out of time.
  document.querySelector('[data-sec="queuePanel"]').classList.toggle('alert', cands.some((c) => c.guardrail?.verdict === 'REVIEW' || (c.needsAction && c.minutesToDeadline <= ALERT_MIN)));
  const agreed = cands.filter((c) => !approvalBlocker(c)).length;
  $('approveAgreed').disabled = !agreed;
  $('approveAgreed').textContent = agreed ? `✓ Approve ${agreed} agreed` : '✓ Approve agreed';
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
  // The queue is redrawn every refresh: put keyboard focus back on the same card or button.
  const active = document.activeElement;
  const keep = active && $('queue').contains(active) ? focusKey(active) : null;
  $('queue').innerHTML = shown.length
    ? listed.map((c) => card(c, s.policy)).join('') +
      (more > 0 ? `<button type="button" class="btn ghost more" data-more="1">Show ${more} more flight${more > 1 ? 's' : ''}</button>` : '')
    : `<div class="empty">${cands.length ? 'No flights in this view.' : 'No connections at risk right now. The agent is watching every inbound ETA.'}</div>`;
  if (keep) document.querySelector(`#queue ${keep}`)?.focus({ preventScroll: true });
}

function focusKey(el) {
  for (const k of ['approve', 'override', 'trace']) if (el.dataset?.[k]) return `[data-${k}="${CSS.escape(el.dataset[k])}"]`;
  const card = el.closest('[data-card]');
  if (card && el.tagName === 'SUMMARY') return `[data-card="${CSS.escape(card.dataset.card)}"] > summary`;
  if (el.dataset?.more) return '[data-more]';
  return null;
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
  await runScenario('atc');
  setTimeout(() => ($('disrupt').disabled = false), 3000);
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

// --- toasts ---------------------------------------------------------------------------
// Short notes at the bottom of the screen: scenario results, bulk approvals, deadline alerts.
function toast(text, { kind = '', action = null, ms = 6000 } = {}) {
  const el = document.createElement('div');
  el.className = `toast ${kind}`;
  el.innerHTML = `<span class="msg">${esc(text)}</span>${action ? `<button type="button" class="btn small ghost">${esc(action.label)}</button>` : ''}<button type="button" class="x" aria-label="Dismiss">✕</button>`;
  el.querySelector('.x').addEventListener('click', () => el.remove());
  if (action) el.querySelector('.btn').addEventListener('click', () => { action.run(); el.remove(); });
  $('toasts').append(el);
  while ($('toasts').children.length > 3) $('toasts').firstElementChild.remove();
  setTimeout(() => el.remove(), ms);
}

// --- disruption scenarios -------------------------------------------------------------
const SCENARIO_MENU = [
  ['atc', '⛈', 'ATC hold', 'Three arrivals into holding'],
  ['storm', '🌩', 'Thunderstorm', 'Up to five arrivals hold longer'],
  ['groundstop', '🛑', 'Ground stop', 'Flights to the hub wait at their origin'],
  ['gatechange', '🚶', 'Gate change', 'Two departures move to a far pier'],
];
$('scenarioMenu').innerHTML = SCENARIO_MENU.map(
  ([key, icon, label, hint]) =>
    `<button type="button" role="menuitem" data-scenario="${key}"><span class="ic" aria-hidden="true">${icon}</span><span class="txt"><b>${esc(label)}</b><span>${esc(hint)}</span></span></button>`,
).join('');

function setScenarioMenu(open, { focus = false } = {}) {
  $('scenarioMenu').hidden = !open;
  $('scenarioBtn').setAttribute('aria-expanded', String(open));
  if (open && focus) $('scenarioMenu').querySelector('button')?.focus();
}
$('scenarioBtn').addEventListener('click', () => setScenarioMenu($('scenarioMenu').hidden, { focus: true }));
document.addEventListener('click', (e) => {
  if (!$('scenarioMenu').hidden && !$('scenarioWrap').contains(e.target)) setScenarioMenu(false);
});
$('scenarioMenu').addEventListener('keydown', (e) => {
  const items = [...$('scenarioMenu').querySelectorAll('button')];
  const i = items.indexOf(document.activeElement);
  if (e.key === 'Escape') {
    setScenarioMenu(false);
    $('scenarioBtn').focus();
  } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
    e.preventDefault();
    items[(i + (e.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length].focus();
  } else return;
  e.stopPropagation();
});
$('scenarioMenu').addEventListener('click', (e) => {
  const b = e.target.closest('[data-scenario]');
  if (!b) return;
  setScenarioMenu(false);
  runScenario(b.dataset.scenario);
});

async function runScenario(name) {
  const label = SCENARIO_MENU.find(([k]) => k === name)?.[2] || name;
  try {
    const res = await api('/api/sim/scenario', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name }) });
    const r = await res.json();
    if (!res.ok) return toast(`${label}: ${r.error || 'failed'}`);
    toast(r.flights?.length ? `${label}: ${r.flights.map(flightNo).join(', ')}` : `${label}: no flights in range right now. Try again in a few minutes.`);
  } catch {
    toast(`${label}: the simulator did not answer`);
  }
  refresh();
}

// --- bulk approval --------------------------------------------------------------------
// Every decision that matches the cost model, in one click. The server checks each flight again
// and skips any that changed in the meantime.
$('approveAgreed').addEventListener('click', async () => {
  const list = (state?.candidates || []).filter((c) => !approvalBlocker(c));
  if (!list.length) return;
  const lines = list.map((c) => `${flightNo(c.outboundFlightId)} → ${c.destination}: ${kindOf(c) === 'hold' ? `hold ${c.decision.holdMinutes} min` : 'depart on time'}`);
  if (!confirm(`Approve ${list.length} decision${list.length === 1 ? '' : 's'} that match${list.length === 1 ? 'es' : ''} the cost model?\n\n${lines.join('\n')}`)) return;
  $('approveAgreed').disabled = true;
  try {
    const res = await api('/api/action/bulk', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ flights: list.map((c) => c.outboundFlightId), whatIf: Object.keys(whatIf).length ? whatIf : null }),
    });
    const r = await res.json();
    const skipped = r.skipped || [];
    toast(`Approved ${r.approved?.length || 0} decision${r.approved?.length === 1 ? '' : 's'}${skipped.length ? ` · skipped ${skipped.map((x) => `${flightNo(x.flight)} (${x.reason})`).join(', ')}` : ''}`);
  } catch {
    toast('Bulk approval failed: the server did not answer');
  }
  refresh();
});

// --- keyboard -------------------------------------------------------------------------
// J/K select the next/previous flight, A approves, O overrides, T opens the trace, 1-4 filter.
function selectCard(id, { focus = false, block = 'nearest' } = {}) {
  queueView.sel = id;
  for (const d of document.querySelectorAll('#queue details[data-card]')) d.classList.toggle('sel', d.dataset.card === id);
  if (!focus) return;
  const sum = document.querySelector(`#queue [data-card="${CSS.escape(id)}"] > summary`);
  sum?.focus({ preventScroll: true });
  sum?.scrollIntoView({ block, behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
}
$('queue').addEventListener('focusin', (e) => {
  const d = e.target.closest('details[data-card]');
  if (d) selectCard(d.dataset.card);
});

/** Bring a flight's card into view, open and selected, whatever the filter. */
function showCard(id) {
  if (!state) return;
  const c = state.candidates.find((x) => x.outboundFlightId === id);
  if (!c) return;
  if (!FILTERS.find(([k]) => k === queueView.filter)[2](c)) queueView.filter = 'all';
  queueView.showAll = true;
  queueView.open.add(id);
  renderQueue(state);
  selectCard(id, { focus: true, block: 'center' });
}

document.addEventListener('keydown', (e) => {
  if (e.defaultPrevented || e.metaKey || e.ctrlKey || e.altKey) return;
  const t = e.target;
  if (['INPUT', 'TEXTAREA', 'SELECT'].includes(t.tagName) || t.isContentEditable) return;
  if (document.querySelector('dialog[open]') || !$('scenarioMenu').hidden) return;
  const k = e.key.length === 1 ? e.key.toLowerCase() : e.key;
  // "?" is Shift+/ on most layouts; some keyboards and tools report the "/" instead.
  if (k === '?' || (k === '/' && e.shiftKey)) {
    e.preventDefault();
    $('keysDialog').showModal();
    return;
  }
  if (!state) return;
  if (['1', '2', '3', '4'].includes(k)) {
    queueView.filter = FILTERS[Number(k) - 1][0];
    renderQueue(state);
    $('queue').scrollTop = 0;
    return;
  }
  const cards = [...document.querySelectorAll('#queue details[data-card]')];
  if (!cards.length) return;
  if (k === 'j' || k === 'k') {
    e.preventDefault();
    const i = cards.findIndex((c) => c.dataset.card === queueView.sel);
    const next = i < 0 ? 0 : Math.max(0, Math.min(cards.length - 1, i + (k === 'j' ? 1 : -1)));
    selectCard(cards[next].dataset.card, { focus: true });
    return;
  }
  const cur = cards.find((c) => c.dataset.card === queueView.sel);
  const btn = cur && { a: '[data-approve]', o: '[data-override]', t: '[data-trace]' }[k];
  if (!btn) return;
  const b = cur.querySelector(btn);
  if (!b) return;
  e.preventDefault();
  cur.open = true;
  if (!b.disabled) b.click();
});
$('keysBtn').addEventListener('click', () => $('keysDialog').showModal());
$('keysClose').addEventListener('click', () => $('keysDialog').close());

// --- deadline alerts ------------------------------------------------------------------
// Off: the countdown chips only. On: a toast, a short chime and (with the tab in the background
// and permission given) a browser notification when a decision has ALERT_MIN minutes left.
const alerts = { on: localStorage.getItem('cg-alerts') === 'on', fired: new Set(), audio: null };
function showAlertsState() {
  $('alertsBtn').textContent = alerts.on ? '🔔 Alerts on' : '🔕 Alerts off';
  $('alertsBtn').setAttribute('aria-pressed', String(alerts.on));
  $('alertsBtn').classList.toggle('on', alerts.on);
}
function audio() {
  const Ctx = window.AudioContext || window.webkitAudioContext;
  if (!Ctx) return null;
  alerts.audio ||= new Ctx();
  if (alerts.audio.state === 'suspended') alerts.audio.resume();
  return alerts.audio;
}
function chime() {
  const ctx = audio();
  if (!ctx) return;
  const t0 = ctx.currentTime;
  for (const [i, f] of [880, 1175].entries()) {
    const o = ctx.createOscillator();
    const g = ctx.createGain();
    o.frequency.value = f;
    g.gain.setValueAtTime(0.0001, t0 + i * 0.18);
    g.gain.exponentialRampToValueAtTime(0.18, t0 + i * 0.18 + 0.02);
    g.gain.exponentialRampToValueAtTime(0.0001, t0 + i * 0.18 + 0.16);
    o.connect(g).connect(ctx.destination);
    o.start(t0 + i * 0.18);
    o.stop(t0 + i * 0.18 + 0.17);
  }
}
$('alertsBtn').addEventListener('click', async () => {
  alerts.on = !alerts.on;
  localStorage.setItem('cg-alerts', alerts.on ? 'on' : 'off');
  showAlertsState();
  if (!alerts.on) return;
  chime(); // a click is a user gesture: the browser lets the page play sound from now on
  if ('Notification' in window && Notification.permission === 'default') {
    try {
      await Notification.requestPermission();
    } catch {}
  }
});
// Alerts left on from an earlier visit: sound is allowed after the first click or key press.
for (const ev of ['pointerdown', 'keydown']) addEventListener(ev, () => alerts.on && audio(), { once: true });
showAlertsState();

function checkDeadlines(s) {
  const urgent = (s.candidates || []).filter((c) => c.needsAction && c.minutesToDeadline != null && c.minutesToDeadline <= ALERT_MIN);
  const ids = new Set(urgent.map((c) => c.outboundFlightId));
  // A flight that stops being urgent (approved, overridden, re-decided) can alert again later.
  for (const id of alerts.fired) if (!ids.has(id)) alerts.fired.delete(id);
  const fresh = urgent.filter((c) => !alerts.fired.has(c.outboundFlightId));
  for (const c of fresh) alerts.fired.add(c.outboundFlightId);
  if (!fresh.length || !alerts.on) return;
  const first = fresh[0];
  const left = (c) => (c.minutesToDeadline <= 0 ? 'out of time' : `${c.minutesToDeadline} min left`);
  const text = fresh.length === 1
    ? `${flightNo(first.outboundFlightId)} → ${first.destination}: ${kindOf(first) === 'hold' ? `hold ${first.decision.holdMinutes} min` : 'decision'} needs you, ${left(first)}`
    : `${fresh.length} decisions need you within ${ALERT_MIN} min: ${fresh.map((c) => flightNo(c.outboundFlightId)).join(', ')}`;
  toast(text, { kind: 'alert', action: { label: 'Show', run: () => showCard(first.outboundFlightId) }, ms: 10000 });
  chime();
  if ('Notification' in window && Notification.permission === 'granted' && document.hidden) {
    const n = new Notification(`Connection Guardian · ${HUB.code}`, { body: text, tag: 'cg-deadline' });
    n.onclick = () => {
      window.focus();
      showCard(first.outboundFlightId);
      n.close();
    };
  }
}

// --- impact today ---------------------------------------------------------------------
// The agent's plan against never holding and always holding, per flight and summed over the day.
// Colours checked with the dataviz validator on the panel surface (#111a2d): violet is the agent,
// amber holding, and never holding is the $0 baseline every net is measured from.
let impactHoverT = null;

function renderImpact(im) {
  if (!im) return;
  if (!im.flights) {
    $('impactStats').innerHTML = '<div class="muted small">Totals start once the agent decides its first flights.</div>';
    $('impactChart').innerHTML = '';
    $('impactNote').textContent = '';
    return;
  }
  const t = im.totals;
  const rows = [
    ['plan', 'Agent plan', t.plan],
    ['always', 'Always hold', t.always],
    ['never', 'Never hold', t.never],
  ];
  const best = Math.max(...rows.map(([, , v]) => v.net));
  const unique = rows.filter(([, , v]) => v.net === best).length === 1;
  $('impactStats').innerHTML = `<table class="impact-table">
    <thead><tr><th scope="col">Strategy</th><th scope="col">Pax protected</th><th scope="col">Net</th></tr></thead>
    <tbody>${rows
      .map(
        ([k, label, v]) =>
          `<tr><th scope="row"><i class="sw ${k}" aria-hidden="true"></i>${label}</th><td class="num">${v.pax.toLocaleString('en-US')} <span class="muted">/ ${im.paxAtRisk.toLocaleString('en-US')}</span></td><td class="num${v.net === best && unique ? ' best' : ''}">${v.net === best && unique ? '<span class="tag ok">best</span> ' : ''}${moneySigned(v.net)}</td></tr>`,
      )
      .join('')}</tbody></table>`;
  $('impactChart').innerHTML = impactChart(im);
  if (impactHoverT != null) showImpactTip(impactHoverT);
  $('impactNote').textContent = `${im.flights} flight${im.flights === 1 ? '' : 's'} decided · ${im.departed} departed · ${im.approved} approved${im.overridden ? ` · ${im.overridden} overridden (counted as no hold)` : ''}. Dashed: flights still to depart.`;
}

let impactGeom = null;
function impactChart(im) {
  const pts = im.series;
  const W = Math.max(240, Math.round($('impactChart').clientWidth || 300));
  const H = 140;
  const pad = { l: 42, r: 8, t: 12, b: 20 };
  let x0 = Math.min(pts[0].t, im.now);
  let x1 = Math.max(pts.at(-1).t, im.now);
  if (x1 - x0 < 30 * 60000) {
    x0 -= 15 * 60000;
    x1 += 15 * 60000;
  }
  const vals = [0, ...pts.flatMap((p) => [p.plan, p.always])];
  let [y0, y1] = [Math.min(...vals), Math.max(...vals)];
  if (y1 - y0 < 1000) y1 = y0 + 1000;
  const step = niceStep((y1 - y0) / 3);
  y0 = Math.floor(y0 / step) * step;
  y1 = Math.ceil(y1 / step) * step;
  const X = (v) => pad.l + ((v - x0) / (x1 - x0)) * (W - pad.l - pad.r);
  const Y = (v) => pad.t + ((y1 - v) / (y1 - y0)) * (H - pad.t - pad.b);
  impactGeom = { pts, X, Y, W, H, pad, x0, x1 };

  // Each series is a step line: the running total jumps when a flight departs. Solid up to now,
  // dashed for flights still to go.
  const steps = (key) => {
    let past = `M${X(x0).toFixed(1)},${Y(0).toFixed(1)}`;
    let future = '';
    let last = 0;
    for (const p of pts) {
      const seg = `H${X(p.t).toFixed(1)}V${Y(p[key]).toFixed(1)}`;
      if (p.t <= im.now) past += seg;
      else future += future ? seg : `M${X(Math.max(im.now, x0)).toFixed(1)},${Y(last).toFixed(1)}${seg}`;
      if (p.t <= im.now) last = p[key];
    }
    if (!future && im.now < x1) past += `H${X(im.now).toFixed(1)}`;
    return { past, future, end: pts.at(-1)[key] };
  };
  const series = [
    ['plan', 'Agent', steps('plan')],
    ['always', 'Always hold', steps('always')],
  ];

  let g = '';
  for (let v = y0; v <= y1 + 1e-6; v += step) {
    g += `<line class="grid${v === 0 ? ' zero' : ''}" x1="${pad.l}" x2="${W - pad.r}" y1="${Y(v).toFixed(1)}" y2="${Y(v).toFixed(1)}"/>`;
    g += `<text class="ax" x="${pad.l - 6}" y="${(Y(v) + 3.5).toFixed(1)}" text-anchor="end">${moneyShort(v)}</text>`;
  }
  const tLabel = (ms) => local(ms).slice(11, 16);
  g += `<text class="ax" x="${pad.l}" y="${H - 5}">${tLabel(x0)}</text><text class="ax" x="${W - pad.r}" y="${H - 5}" text-anchor="end">${tLabel(x1)}</text>`;
  if (im.now > x0 && im.now < x1) {
    const nx = X(im.now).toFixed(1);
    g += `<line class="now" x1="${nx}" x2="${nx}" y1="${pad.t - 4}" y2="${H - pad.b}"/><text class="ax now-l" x="${nx}" y="${H - 5}" text-anchor="middle">now</text>`;
  }
  for (const [k, , st] of series) {
    g += `<path class="ln ${k}" d="${st.past}"/>`;
    if (st.future) g += `<path class="ln ${k} future" d="${st.future}"/>`;
  }
  // End markers with the running total, nudged apart when they meet. Labels use text ink; the
  // dot beside each carries the series colour.
  const ends = series.map(([k, label, st]) => ({ k, label, v: st.end, y: Y(st.end) })).sort((a, b) => a.y - b.y);
  for (let i = 1; i < ends.length; i++) if (ends[i].y - ends[i - 1].y < 13) ends[i].y = ends[i - 1].y + 13;
  const ex = X(pts.at(-1).t);
  for (const e of ends) {
    g += `<circle class="dot ${e.k}" cx="${ex.toFixed(1)}" cy="${Y(e.v).toFixed(1)}" r="3.5"/>`;
  }
  g += `<rect class="hit" x="${pad.l}" y="0" width="${W - pad.l - pad.r}" height="${H}"/>`;
  const legend = ends
    .map((e) => `<span><i class="sw ${e.k}" aria-hidden="true"></i>${e.label} <b class="num">${moneyShort(e.v)}</b></span>`)
    .join('');
  return `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Running net benefit over the day: agent ${moneyShort(ends.find((e) => e.k === 'plan').v)}, always hold ${moneyShort(ends.find((e) => e.k === 'always').v)}, never hold $0">${g}<g class="cross" hidden></g></svg>
    <div class="impact-legend">${legend}<span><i class="sw never" aria-hidden="true"></i>Never hold <b class="num">$0</b></span></div>
    <div class="impact-tip" hidden></div>`;
}

function niceStep(raw) {
  const p = 10 ** Math.floor(Math.log10(Math.max(1, raw)));
  const m = raw / p;
  return (m <= 1 ? 1 : m <= 2 ? 2 : m <= 5 ? 5 : 10) * p;
}

function showImpactTip(t) {
  const geo = impactGeom;
  const svg = $('impactChart').querySelector('svg');
  const tip = $('impactChart').querySelector('.impact-tip');
  if (!geo || !svg || !tip) return;
  // Nearest flight by departure time.
  const p = geo.pts.reduce((a, b) => (Math.abs(b.t - t) < Math.abs(a.t - t) ? b : a));
  impactHoverT = p.t;
  const x = geo.X(p.t);
  const cross = svg.querySelector('.cross');
  cross.removeAttribute('hidden');
  cross.innerHTML = `<line x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${geo.pad.t - 4}" y2="${geo.H - geo.pad.b}"/>${['plan', 'always'].map((k) => `<circle class="dot ${k}" cx="${x.toFixed(1)}" cy="${geo.Y(p[k]).toFixed(1)}" r="4"/>`).join('')}`;
  tip.hidden = false;
  tip.innerHTML = `<div class="muted">${local(p.t).slice(11, 16)} ${esc(HUB.tz.label)} · after ${esc(flightNo(p.id))}</div>
    <div><i class="sw plan"></i>Agent <b class="num">${moneySigned(p.plan)}</b></div>
    <div><i class="sw always"></i>Always hold <b class="num">${moneySigned(p.always)}</b></div>
    <div><i class="sw never"></i>Never hold <b class="num">$0</b></div>`;
  const box = $('impactChart').getBoundingClientRect();
  const sx = box.width / geo.W;
  const left = x * sx;
  tip.style.left = `${Math.min(box.width - tip.offsetWidth - 4, Math.max(4, left + 10 + tip.offsetWidth > box.width ? left - tip.offsetWidth - 10 : left + 10))}px`;
}
$('impactChart').addEventListener('pointermove', (e) => {
  const geo = impactGeom;
  const svg = $('impactChart').querySelector('svg');
  if (!geo || !svg) return;
  const r = svg.getBoundingClientRect();
  const x = ((e.clientX - r.left) / r.width) * geo.W;
  if (x < geo.pad.l || x > geo.W - geo.pad.r) return;
  showImpactTip(geo.x0 + ((x - geo.pad.l) / (geo.W - geo.pad.l - geo.pad.r)) * (geo.x1 - geo.x0));
});
$('impactChart').addEventListener('pointerleave', () => {
  impactHoverT = null;
  $('impactChart').querySelector('.cross')?.setAttribute('hidden', '');
  const tip = $('impactChart').querySelector('.impact-tip');
  if (tip) tip.hidden = true;
});
// Redraw at the new width (the chart is drawn at its pixel size so text stays crisp).
let impactWidth = 0;
new ResizeObserver(() => {
  const w = Math.round($('impactChart').clientWidth);
  if (w === impactWidth) return;
  impactWidth = w;
  if (state?.impact?.flights) renderImpact(state.impact);
}).observe($('impactChart'));
