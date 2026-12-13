// The dashboard's /api/* for the static build (Vercel): the same SimSource the Node server uses in
// simulation mode, run in the browser. Answers the requests app.js makes with fetch-style Responses,
// so the dashboard code is identical with and without a server.

import { SimSource, actionRecord, parseWhatIf } from '/shared/sim-source.mjs';

const json = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });

export function createLocalApi(hub) {
  const source = new SimSource({ hub });
  source.start();
  const actions = {};
  const audit = [];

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
      const c = source.view(actions).candidates.find((x) => x.outboundFlightId === flight);
      const record = actionRecord(c, { flight, action, note, whatIf, at: new Date(source.now ? source.now() : Date.now()).toISOString() });
      source.applyAction(flight, action, note);
      actions[flight] = { ...record, published: false, reason: 'simulation' };
      audit.unshift(actions[flight]);
      if (audit.length > 500) audit.length = 500;
      return json({ ok: true, ...actions[flight] });
    }
    if (method === 'POST' && p === '/api/sim/disrupt') return json({ held: source.disrupt() });
    if (method === 'POST' && p === '/api/sim/speed') {
      source.setSpeed(Math.max(1, Math.min(60, Number(body.speed) || 1)));
      return json({ ok: true });
    }
    return json({ error: 'not found' }, 404);
  }
  api.stop = () => source.stop();
  return api;
}
