// Connection Guardian: ops dashboard server. Zero dependencies (Node 20+).
//
//   node app/server/index.mjs            # live if Confluent credentials are configured, else simulation
//   MODE=sim node app/server/index.mjs   # force the offline simulator

import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { join, extname, normalize } from 'node:path';
import { loadConfig, ROOT } from './config.mjs';
import { LightningQueryApi, RtceMcpClient, basicAuth } from './lightning.mjs';
import { LiveSource } from './live-source.mjs';
import { SimSource } from '../shared/sim-source.mjs';
import { HUBS, actionRecord, parseWhatIf, approvalBlocker } from '../shared/hub.mjs';

const cfg = loadConfig();
const PUBLIC = join(ROOT, 'app', 'public');
const SHARED = join(ROOT, 'app', 'shared');

function makeSource() {
  if (cfg.mode === 'live') {
    if (!cfg.liveReady) {
      console.error('MODE=live but Confluent credentials are incomplete. See .env.example.');
      process.exit(1);
    }
    const client =
      cfg.transport === 'mcp'
        ? new RtceMcpClient({ endpoint: cfg.mcpEndpoint, apiKey: cfg.apiKey, apiSecret: cfg.apiSecret })
        : new LightningQueryApi({ endpoint: cfg.queryEndpoint, environmentId: cfg.environmentId, clusterId: cfg.clusterId, apiKey: cfg.apiKey, apiSecret: cfg.apiSecret });
    return new LiveSource(client, { refreshMs: cfg.refreshMs, hub: cfg.hub });
  }
  return new SimSource({ speed: cfg.simSpeed, hub: cfg.hub });
}

const primary = makeSource();
primary.start();
const primaryHub = primary.hub || cfg.hub;

// Controller approvals / overrides. Kept in memory and, when configured, published to Kafka
// (topic ops_actions) through the Confluent Cloud REST API so downstream systems can act.
const actionLog = [];

// Each hub has its own source and controller actions. Simulation starts a simulator for any hub
// the dashboard's airport switcher asks for (?hub=DPS) on first use; live mode serves the one hub
// the Confluent pipeline computes and ignores ?hub=.
const hubs = new Map([[primaryHub, { source: primary, actions: {}, audit: [] }]]);
function hubFor(url) {
  const code = String(url.searchParams.get('hub') || '').toUpperCase();
  if (cfg.mode === 'live' || !HUBS[code]) return hubs.get(primaryHub);
  if (!hubs.has(code)) {
    const source = new SimSource({ speed: cfg.simSpeed, hub: code });
    source.start();
    hubs.set(code, { source, actions: {}, audit: [] });
  }
  return hubs.get(code);
}

async function publishAction(record) {
  const k = cfg.kafkaRest;
  if (!k.endpoint || !k.apiKey || !cfg.clusterId) return { published: false, reason: 'Kafka REST not configured' };
  const url = `${k.endpoint}/kafka/v3/clusters/${cfg.clusterId}/topics/${encodeURIComponent(k.topic)}/records`;
  const res = await fetch(url, {
    method: 'POST',
    headers: { Authorization: basicAuth(k.apiKey, k.apiSecret), 'Content-Type': 'application/json' },
    body: JSON.stringify({ key: { type: 'STRING', data: record.outbound_flight_id }, value: { type: 'JSON', data: record } }),
  });
  const body = await res.text();
  if (!res.ok) return { published: false, reason: `HTTP ${res.status}: ${body.slice(0, 200)}` };
  return { published: true, topic: k.topic };
}

const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.mjs': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml', '.json': 'application/json' };

function send(res, status, body, type = 'application/json') {
  const payload = typeof body === 'string' || Buffer.isBuffer(body) ? body : JSON.stringify(body);
  res.writeHead(status, { 'Content-Type': type, 'Cache-Control': 'no-store' });
  res.end(payload);
}

async function readBody(req) {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const text = Buffer.concat(chunks).toString('utf8');
  try {
    return text ? JSON.parse(text) : {};
  } catch {
    return {};
  }
}

async function serveStatic(res, base, rel) {
  const path = normalize(join(base, rel));
  if (!path.startsWith(base)) return send(res, 403, { error: 'forbidden' });
  try {
    const data = await readFile(path);
    send(res, 200, data, MIME[extname(path)] || 'application/octet-stream');
  } catch {
    send(res, 404, { error: 'not found' });
  }
}

function stateBody({ source, actions }, whatIf = null) {
  const view = source.view(actions, whatIf);
  return {
    mode: source.mode(),
    hub: source.hub || cfg.hub,
    transport: cfg.mode === 'live' ? cfg.transport : 'simulator',
    now: new Date(source.now ? source.now() : Date.now()).toISOString(),
    status: source.status,
    activity: [...actionLog, ...source.activity].sort((a, b) => (a.ts < b.ts ? 1 : -1)).slice(0, 30),
    ...view,
  };
}

/** Record a controller's approve/override: apply it to the source, publish it, log it. */
async function applyAction(hub, view, { flight, action, note = '', whatIf = null }) {
  const { source, actions, audit } = hub;
  const c = view.candidates.find((x) => x.outboundFlightId === flight);
  const record = actionRecord(c, { flight, action, note, whatIf, at: new Date(source.now ? source.now() : Date.now()).toISOString() });
  if (source.applyAction) source.applyAction(flight, action, note);
  const pub = cfg.mode === 'live' ? await publishAction(record) : { published: false, reason: 'simulation' };
  actions[flight] = { ...record, ...pub };
  audit.unshift(actions[flight]);
  if (audit.length > 500) audit.length = 500;
  if (cfg.mode === 'live') {
    actionLog.unshift({ ts: record.at, kind: 'action', text: `${action === 'APPROVE' ? 'Approved' : 'Overridden'}: ${flight.split('-')[0]}${pub.published ? ` → ${pub.topic}` : ''}` });
  }
  return actions[flight];
}

/**
 * Approve every listed flight (all flights when none are listed) that may be approved in bulk:
 * decided, current, not acted on and matching the cost model (approvalBlocker). Each flight is
 * checked again here, so one that changed after the controller clicked is skipped with the reason.
 */
async function bulkApprove(hub, { flights = null, whatIf = null }) {
  const view = hub.source.view(hub.actions);
  const listed = Array.isArray(flights);
  const wanted = [...new Set(listed ? flights.map(String) : view.candidates.map((c) => c.outboundFlightId))];
  const approved = [];
  const skipped = [];
  for (const flight of wanted) {
    const c = view.candidates.find((x) => x.outboundFlightId === flight);
    const why = hub.actions[flight] ? 'already decided' : approvalBlocker(c);
    if (why) {
      if (listed) skipped.push({ flight, reason: why });
      continue;
    }
    await applyAction(hub, view, { flight, action: 'APPROVE', note: 'bulk approval', whatIf });
    approved.push(flight);
  }
  return { ok: true, approved, skipped };
}

const server = createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  try {
    const hub = p.startsWith('/api/') ? hubFor(url) : null;
    const { source, actions, audit } = hub || {};
    if (req.method === 'GET' && p === '/api/state') return send(res, 200, stateBody(hub, parseWhatIf(url.searchParams.get('whatif'))));
    if (req.method === 'GET' && p === '/api/audit') return send(res, 200, { hub: source.hub || cfg.hub, entries: audit });
    if (req.method === 'GET' && p === '/api/health') return send(res, 200, { ok: true, mode: source.mode(), status: source.status });
    if (req.method === 'GET' && p === '/api/passenger') {
      const pid = url.searchParams.get('id');
      if (!pid) return send(res, 200, { samples: await source.samplePassengers(6) });
      return send(res, 200, await source.passenger(pid));
    }
    if (req.method === 'GET' && p === '/api/trace') {
      const rid = url.searchParams.get('request_id');
      return send(res, 200, { requestId: rid, events: rid ? await source.trace(rid) : [] });
    }
    if (req.method === 'POST' && p === '/api/action') {
      const { flight, action, note = '', whatIf = null } = await readBody(req);
      if (!flight || !['APPROVE', 'OVERRIDE'].includes(action)) return send(res, 400, { error: 'flight and action (APPROVE|OVERRIDE) required' });
      return send(res, 200, { ok: true, ...(await applyAction(hub, source.view(actions), { flight, action, note, whatIf })) });
    }
    if (req.method === 'POST' && p === '/api/action/bulk') return send(res, 200, await bulkApprove(hub, await readBody(req)));
    if (req.method === 'POST' && p === '/api/sim/disrupt') {
      if (!source.disrupt) return send(res, 400, { error: 'only in simulation mode' });
      return send(res, 200, { held: source.disrupt() });
    }
    if (req.method === 'POST' && p === '/api/sim/scenario') {
      if (!source.scenario) return send(res, 400, { error: 'only in simulation mode' });
      const { name } = await readBody(req);
      const result = source.scenario(String(name || ''));
      return result ? send(res, 200, result) : send(res, 400, { error: 'unknown scenario' });
    }
    if (req.method === 'POST' && p === '/api/sim/speed') {
      if (!source.setSpeed) return send(res, 400, { error: 'only in simulation mode' });
      const { speed = 1 } = await readBody(req);
      source.setSpeed(Math.max(1, Math.min(60, Number(speed) || 1)));
      return send(res, 200, { ok: true });
    }
    if (req.method === 'GET' && p.startsWith('/shared/')) return serveStatic(res, SHARED, p.slice('/shared/'.length));
    if (req.method === 'GET') return serveStatic(res, PUBLIC, p === '/' ? 'index.html' : p.slice(1));
    send(res, 405, { error: 'method not allowed' });
  } catch (e) {
    console.error(e);
    send(res, 500, { error: e.message });
  }
});

server.listen(cfg.port, () => {
  const how = cfg.mode === 'live' ? `LIVE · Lightning Tables via ${cfg.transport === 'mcp' ? 'Real-Time Context Engine (MCP)' : 'Query API'}` : 'SIMULATION (no Confluent credentials)';
  console.log(`Connection Guardian on http://localhost:${cfg.port}  [${how}]`);
});

for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { for (const h of hubs.values()) h.source.stop(); server.close(); process.exit(0); });
