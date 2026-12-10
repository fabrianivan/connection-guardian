// Clients for Confluent Lightning Tables.
//
// Two transports, same result shape ({ columns, rows, latencyMs }):
//   - LightningQueryApi: the HTTP Query API, POST https://sql.<region>.aws.confluent.cloud/query/v1
//   - RtceMcpClient: the Real-Time Context Engine (the MCP interface to Lightning Tables),
//     calling its queryData tool over streamable HTTP.
// Both authenticate with HTTP Basic using a Confluent Cloud Global API key.

const NUMERIC = new Set(['TINYINT', 'SMALLINT', 'INTEGER', 'INT', 'BIGINT', 'FLOAT', 'REAL', 'DOUBLE', 'DECIMAL', 'NUMERIC']);

export class LightningError extends Error {
  constructor(message, { status, code, table } = {}) {
    super(message);
    this.status = status;
    this.code = code;
    this.table = table;
  }
  /** True when the table does not exist or has no Lightning Table enabled yet. */
  get missingTable() {
    return this.status === 404 || /not found|does not exist|unknown table|not queryable|no such|not enabled|object .* not found/i.test(this.message);
  }
}

export function basicAuth(key, secret) {
  return `Basic ${Buffer.from(`${key}:${secret}`).toString('base64')}`;
}

/** Find { schema: { columns }, data } anywhere in a response body and turn it into row objects. */
export function parseResultSet(body) {
  const rs = findResultSet(body);
  if (!rs) return { columns: [], rows: [] };
  const cols = (rs.schema?.columns || []).map((c) => ({ name: c.name, type: String(c.type?.type || c.type || '').toUpperCase() }));
  const rows = (rs.data || []).map((d) => {
    const values = Array.isArray(d) ? d : Array.isArray(d?.row) ? d.row : null;
    if (!values) return d;
    const o = {};
    cols.forEach((c, i) => {
      o[c.name] = convert(values[i], c.type);
    });
    return o;
  });
  return { columns: cols.map((c) => c.name), rows };
}

function findResultSet(x, depth = 0) {
  if (!x || typeof x !== 'object' || depth > 4) return null;
  if (x.schema && Array.isArray(x.schema.columns) && Array.isArray(x.data)) return x;
  for (const k of ['result', 'rows', 'results', 'data']) {
    const r = findResultSet(x[k], depth + 1);
    if (r) return r;
  }
  return null;
}

function convert(v, type) {
  if (v == null) return null;
  if (NUMERIC.has(type) && typeof v === 'string' && v.trim() !== '') {
    const n = Number(v);
    return Number.isFinite(n) ? n : v;
  }
  if (type === 'BOOLEAN' && typeof v === 'string') return v.toLowerCase() === 'true';
  return v;
}

function errorFrom(body, status, table) {
  const e = Array.isArray(body?.errors) ? body.errors[0] : body?.error || body;
  const msg = (typeof e === 'string' ? e : e?.detail || e?.message || e?.title) || `HTTP ${status}`;
  return new LightningError(msg, { status, code: e?.code, table });
}

/** Lightning Tables HTTP Query API. */
export class LightningQueryApi {
  constructor({ endpoint, environmentId, clusterId, apiKey, apiSecret, fetchImpl = globalThis.fetch, pollTimeoutMs = 15000 }) {
    if (!endpoint || !environmentId || !clusterId || !apiKey || !apiSecret) throw new Error('Lightning Query API needs endpoint, environment, cluster and a Global API key');
    this.endpoint = endpoint.replace(/\/+$/, '');
    this.environmentId = environmentId;
    this.clusterId = clusterId;
    this.auth = basicAuth(apiKey, apiSecret);
    this.fetch = fetchImpl;
    this.pollTimeoutMs = pollTimeoutMs;
    this.transport = 'query-api';
    this.maxRows = 5000;
  }

  async query(table, sql, { maxRows = 1000 } = {}) {
    const t0 = Date.now();
    const res = await this.fetch(this.endpoint, {
      method: 'POST',
      headers: { Authorization: this.auth, 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({
        catalog_name: this.environmentId,
        database_name: this.clusterId,
        query: sql,
        options: { max_result_rows: maxRows, result_format: 'JSON' },
        client_info: { application: 'connection-guardian' },
      }),
    });
    const body = await readJson(res);
    if (res.status === 202) {
      const location = res.headers.get('location') || body?.location || body?.status_url;
      if (!location) throw new LightningError('Query accepted (202) but no status location returned', { status: 202, table });
      const result = await this.#poll(new URL(location, this.endpoint).toString(), table);
      return { ...parseResultSet(result), latencyMs: Date.now() - t0 };
    }
    if (!res.ok) throw errorFrom(body, res.status, table);
    return { ...parseResultSet(body), latencyMs: Date.now() - t0 };
  }

  async #poll(url, table) {
    const deadline = Date.now() + this.pollTimeoutMs;
    let wait = 150;
    while (Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, wait));
      wait = Math.min(1000, wait * 2);
      const res = await this.fetch(url, { headers: { Authorization: this.auth, Accept: 'application/json' } });
      const body = await readJson(res);
      if (!res.ok) throw errorFrom(body, res.status, table);
      const state = String(body?.state || body?.status?.state || body?.phase || '').toUpperCase();
      if (state === 'FAILED') throw errorFrom(body?.status || body, 500, table);
      if (state === 'SUCCEEDED' || state === 'COMPLETED') {
        const urls = body.result_urls || body.status?.result_urls || [];
        const merged = { schema: null, data: [] };
        for (const u of urls) {
          // Presigned URLs: no Authorization header.
          const part = await readJson(await this.fetch(u));
          const rs = findResultSet(part);
          if (rs) {
            merged.schema ||= rs.schema;
            merged.data.push(...rs.data);
          }
        }
        return merged.schema ? merged : body;
      }
    }
    throw new LightningError(`Query still running after ${this.pollTimeoutMs} ms`, { status: 504, table });
  }
}

/** Real-Time Context Engine: MCP interface to Lightning Tables (tools listTopics, getMetadata, queryData). */
export class RtceMcpClient {
  constructor({ endpoint, apiKey, apiSecret, authorization, fetchImpl = globalThis.fetch }) {
    if (!endpoint || !(authorization || (apiKey && apiSecret))) throw new Error('RTCE MCP needs the endpoint and a Global API key');
    this.endpoint = endpoint;
    this.auth = authorization || basicAuth(apiKey, apiSecret);
    this.fetch = fetchImpl;
    this.sessionId = null;
    this.initialized = null;
    this.nextId = 1;
    this.transport = 'mcp';
    this.maxRows = 200; // RTCE caps queryData at 200 rows
  }

  async #post(payload) {
    const headers = {
      Authorization: this.auth,
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
      'MCP-Protocol-Version': '2025-06-18',
    };
    if (this.sessionId) headers['Mcp-Session-Id'] = this.sessionId;
    const res = await this.fetch(this.endpoint, { method: 'POST', headers, body: JSON.stringify(payload) });
    const sid = res.headers.get('mcp-session-id');
    if (sid) this.sessionId = sid;
    if (res.status === 202 || payload.id == null) return null;
    const text = await res.text();
    if (!res.ok) {
      if (res.status === 404 && this.sessionId) this.sessionId = null; // session expired
      let body = text;
      try {
        body = JSON.parse(text);
      } catch {}
      throw errorFrom(body, res.status);
    }
    const ct = res.headers.get('content-type') || '';
    const messages = ct.includes('text/event-stream') ? parseSse(text) : [JSON.parse(text)];
    const msg = messages.find((m) => m && m.id === payload.id) || messages.at(-1);
    if (msg?.error) throw new LightningError(msg.error.message || 'MCP error', { code: msg.error.code });
    return msg?.result;
  }

  async #ensureSession() {
    if (this.initialized) return this.initialized;
    this.initialized = (async () => {
      await this.#post({
        jsonrpc: '2.0',
        id: this.nextId++,
        method: 'initialize',
        params: { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'connection-guardian', version: '1.0.0' } },
      });
      await this.#post({ jsonrpc: '2.0', method: 'notifications/initialized' });
    })().catch((e) => {
      this.initialized = null;
      throw e;
    });
    return this.initialized;
  }

  async callTool(name, args) {
    await this.#ensureSession();
    let result;
    try {
      result = await this.#post({ jsonrpc: '2.0', id: this.nextId++, method: 'tools/call', params: { name, arguments: args } });
    } catch (e) {
      if (e.status === 404 || e.status === 400) {
        // Session lost: start a new one and retry once.
        this.initialized = null;
        this.sessionId = null;
        await this.#ensureSession();
        result = await this.#post({ jsonrpc: '2.0', id: this.nextId++, method: 'tools/call', params: { name, arguments: args } });
      } else throw e;
    }
    const text = (result?.content || []).filter((c) => c.type === 'text').map((c) => c.text).join('');
    let body = result?.structuredContent;
    if (!body) {
      try {
        body = JSON.parse(text);
      } catch {
        body = { status: result?.isError ? 'error' : 'success', message: text };
      }
    }
    if (result?.isError || (body?.status && String(body.status).toLowerCase() !== 'success')) {
      throw new LightningError(body?.message || body?.error?.message || text || 'queryData failed', { table: args?.topic_name });
    }
    return body;
  }

  async query(table, sql, { maxRows = 200 } = {}) {
    const t0 = Date.now();
    const body = await this.callTool('queryData', { topic_name: table, query: sql, max_result_rows: Math.min(200, Math.max(1, maxRows)) });
    return { ...parseResultSet(body), latencyMs: Date.now() - t0 };
  }
}

export function parseSse(text) {
  const out = [];
  for (const block of text.split(/\r?\n\r?\n/)) {
    const data = block
      .split(/\r?\n/)
      .filter((l) => l.startsWith('data:'))
      .map((l) => l.slice(5).trimStart())
      .join('\n');
    if (!data) continue;
    try {
      out.push(JSON.parse(data));
    } catch {}
  }
  return out;
}

async function readJson(res) {
  const text = await res.text();
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch {
    return { message: text.slice(0, 500) };
  }
}

/** SQL string literal. */
export const lit = (v) => `'${String(v).replaceAll("'", "''")}'`;
/** Identifier quoted the way Lightning Tables expects (case-sensitive double quotes). */
export const id = (name) => `"${String(name).replaceAll('"', '""')}"`;
