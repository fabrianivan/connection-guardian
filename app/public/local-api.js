// The dashboard's /api/* for the static build (Vercel): the same SimSource the Node server uses in
// simulation mode, run in the browser. Answers the requests app.js makes with fetch-style Responses,
// so the dashboard code is identical with and without a server.

import { SimSource, actionRecord, parseWhatIf, approvalBlocker } from '/shared/sim-source.mjs';

const json = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });

export function createLocalApi(hub) {
  const source = new SimSource({ hub });
  source.start();
  const actions = {};
  const audit = [];

  function applyAction(view, { flight, action, note = '', whatIf = null }) {
    const c = view.candidates.find((x) => x.outboundFlightId === flight);
    const record = actionRecord(c, { flight, action, note, whatIf, at: new Date(source.now()).toISOString() });
    source.applyAction(flight, action, note);
    actions[flight] = { ...record, published: false, reason: 'simulation' };
    audit.unshift(actions[flight]);
    if (audit.length > 500) audit.length = 500;
    return actions[flight];
  }

  // Same rules as the server's bulk approval: every flight is checked again before it is approved.
  function bulkApprove({ flights = null, whatIf = null }) {
    const view = source.view(actions);
    const listed = Array.isArray(flights);
    const wanted = [...new Set(listed ? flights.map(String) : view.candidates.map((c) => c.outboundFlightId))];
    const approved = [];
    const skipped = [];
    for (const flight of wanted) {
      const why = actions[flight] ? 'already decided' : approvalBlocker(view.candidates.find((x) => x.outboundFlightId === flight));
      if (why) {
        if (listed) skipped.push({ flight, reason: why });
        continue;
      }
      applyAction(view, { flight, action: 'APPROVE', note: 'bulk approval', whatIf });
      approved.push(flight);
    }
    return { ok: true, approved, skipped };
  }

  async function api(input, init = {}) {
    const url = new URL(input, location.origin);
    const p = url.pathname;
    const method = String(init.method || 'GET').toUpperCase();
    let body = {};
    try {
      body = init.body ? JSON.parse(init.body) : {};
    } catch {
      body = {};
    }

    if (method === 'GET' && p === '/api/state') {
      return json({
        mode: 'sim',
        hub: source.hub,
        transport: 'browser',
        now: new Date(source.now()).toISOString(),
        status: source.status,
        activity: [...source.activity].sort((a, b) => (a.ts < b.ts ? 1 : -1)).slice(0, 30),
        ...source.view(actions, parseWhatIf(url.searchParams.get('whatif'))),
      });
    }
    if (method === 'GET' && p === '/api/audit') return json({ hub: source.hub, entries: audit });
    if (method === 'GET' && p === '/api/passenger') {
      const pid = url.searchParams.get('id');
      return json(pid ? await source.passenger(pid) : { samples: await source.samplePassengers(6) });
    }
    if (method === 'GET' && p === '/api/trace') {
      const rid = url.searchParams.get('request_id');
      return json({ requestId: rid, events: rid ? await source.trace(rid) : [] });
    }
    if (method === 'POST' && p === '/api/action') {
      const { flight, action, note = '', whatIf = null } = body;
      if (!flight || !['APPROVE', 'OVERRIDE'].includes(action)) return json({ error: 'flight and action (APPROVE|OVERRIDE) required' }, 400);
      return json({ ok: true, ...applyAction(source.view(actions), { flight, action, note, whatIf }) });
    }
    if (method === 'POST' && p === '/api/action/bulk') return json(bulkApprove(body));
    if (method === 'POST' && p === '/api/sim/disrupt') return json({ held: source.disrupt() });
    if (method === 'POST' && p === '/api/sim/scenario') {
      const result = source.scenario(String(body.name || ''));
      return result ? json(result) : json({ error: 'unknown scenario' }, 400);
    }
    if (method === 'POST' && p === '/api/sim/speed') {
      source.setSpeed(Math.max(1, Math.min(60, Number(body.speed) || 1)));
      return json({ ok: true });
    }
    return json({ error: 'not found' }, 404);
  }
  api.stop = () => source.stop();
  return api;
}
