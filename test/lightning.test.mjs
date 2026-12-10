import { test } from 'node:test';
import assert from 'node:assert/strict';
import { parseResultSet, parseSse, LightningQueryApi, RtceMcpClient, LightningError } from '../app/server/lightning.mjs';

// Exact shape returned by the Real-Time Context Engine's queryData tool (captured from the live cluster).
const RTCE_BODY = {
  status: 'success',
  rows: {
    schema: {
      columns: [
        { name: 'key', type: { length: 2147483647, nullable: false, type: 'VARCHAR' } },
        { name: 'available_rooms', type: { nullable: true, type: 'INTEGER' } },
        { name: 'nightly_rate', type: { precision: 10, scale: 2, nullable: true, type: 'DECIMAL' } },
        { name: 'as_of', type: { precision: 6, nullable: true, type: 'TIMESTAMP_WITHOUT_TIME_ZONE' } },
      ],
    },
    data: [
      { row: ['Grand Hyatt at SFO', '0', '329.00', '2026-12-10 10:40:30.000000'] },
      { row: ['SFO Airport Marriott Waterfront', '149', '229.00', '2026-12-10 10:40:30.000000'] },
    ],
  },
};

test('parses RTCE rows into typed objects', () => {
  const { columns, rows } = parseResultSet(RTCE_BODY);
  assert.deepEqual(columns, ['key', 'available_rooms', 'nightly_rate', 'as_of']);
  assert.deepEqual(rows[1], { key: 'SFO Airport Marriott Waterfront', available_rooms: 149, nightly_rate: 229, as_of: '2026-12-10 10:40:30.000000' });
});

test('parses Query API style results (result.schema/result.data, array rows)', () => {
  const body = { result: { schema: { columns: [{ name: 'key', type: 'VARCHAR' }, { name: 'pax', type: 'BIGINT' }] }, data: [['RA689-20261210|RA417-20261210', '7']] } };
  assert.deepEqual(parseResultSet(body).rows, [{ key: 'RA689-20261210|RA417-20261210', pax: 7 }]);
});

function fakeFetch(routes) {
  const calls = [];
  const fn = async (url, init = {}) => {
    calls.push({ url: String(url), init });
    const handler = routes.find(([m]) => (typeof m === 'string' ? String(url) === m : m.test(String(url))));
    if (!handler) throw new Error(`unexpected fetch ${url}`);
    const r = await handler[1](String(url), init, calls);
    return new Response(typeof r.body === 'string' ? r.body : JSON.stringify(r.body), { status: r.status || 200, headers: r.headers || { 'content-type': 'application/json' } });
  };
  fn.calls = calls;
  return fn;
}

test('Query API: sends env/cluster/query with Basic auth and parses 200', async () => {
  const fetchImpl = fakeFetch([[/query\/v1$/, async () => ({ body: { result: RTCE_BODY.rows } })]]);
  const api = new LightningQueryApi({ endpoint: 'https://sql.us-east-1.aws.confluent.cloud/query/v1', environmentId: 'env-1', clusterId: 'lkc-1', apiKey: 'K', apiSecret: 'S', fetchImpl });
  const r = await api.query('hotel_inventory', 'SELECT * FROM "hotel_inventory"');
  assert.equal(r.rows.length, 2);
  const sent = JSON.parse(fetchImpl.calls[0].init.body);
  assert.equal(sent.catalog_name, 'env-1');
  assert.equal(sent.database_name, 'lkc-1');
  assert.equal(sent.options.result_format, 'JSON');
  assert.equal(fetchImpl.calls[0].init.headers.Authorization, `Basic ${Buffer.from('K:S').toString('base64')}`);
});

test('Query API: follows 202 → status polling → presigned result URLs', async () => {
  const fetchImpl = fakeFetch([
    [/query\/v1$/, async () => ({ status: 202, body: { statement_id: 'st-1' }, headers: { location: '/query/v1/jobs/env-1/lkc-1/hotel_inventory/st-1/status', 'content-type': 'application/json' } })],
    [/st-1\/status$/, async (_u, _i, calls) => ({ body: calls.filter((c) => c.url.endsWith('/status')).length < 2 ? { state: 'RUNNING' } : { state: 'SUCCEEDED', result_urls: ['https://s3.example/part-0'] } })],
    ['https://s3.example/part-0', async (_u, init) => {
      assert.equal(init?.headers?.Authorization, undefined, 'presigned download must not carry credentials');
      return { body: { result: RTCE_BODY.rows } };
    }],
  ]);
  const api = new LightningQueryApi({ endpoint: 'https://sql.us-east-1.aws.confluent.cloud/query/v1', environmentId: 'env-1', clusterId: 'lkc-1', apiKey: 'K', apiSecret: 'S', fetchImpl });
  const r = await api.query('hotel_inventory', 'SELECT * FROM "hotel_inventory"');
  assert.equal(r.rows[0].key, 'Grand Hyatt at SFO');
});

test('Query API: surfaces errors and recognises a missing table', async () => {
  const fetchImpl = fakeFetch([[/query\/v1$/, async () => ({ status: 404, body: { errors: [{ detail: 'Table hold_decisions not found' }] } })]]);
  const api = new LightningQueryApi({ endpoint: 'https://x/query/v1', environmentId: 'e', clusterId: 'c', apiKey: 'K', apiSecret: 'S', fetchImpl });
  await assert.rejects(api.query('hold_decisions', 'SELECT 1'), (e) => e instanceof LightningError && e.missingTable);
});

test('RTCE MCP client: initialize, keep session id, call queryData over SSE', async () => {
  const fetchImpl = fakeFetch([
    [/context-engine/, async (_u, init) => {
      const msg = JSON.parse(init.body);
      if (msg.method === 'initialize') return { body: { jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-06-18' } }, headers: { 'content-type': 'application/json', 'mcp-session-id': 'sess-9' } };
      if (msg.method === 'notifications/initialized') return { status: 202, body: '' };
      assert.equal(init.headers['Mcp-Session-Id'], 'sess-9');
      assert.equal(msg.params.name, 'queryData');
      assert.equal(msg.params.arguments.max_result_rows, 200);
      const result = { content: [{ type: 'text', text: JSON.stringify(RTCE_BODY) }] };
      return { body: `event: message\ndata: ${JSON.stringify({ jsonrpc: '2.0', id: msg.id, result })}\n\n`, headers: { 'content-type': 'text/event-stream' } };
    }],
  ]);
  const mcp = new RtceMcpClient({ endpoint: 'https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/o/environments/e/kafka-clusters/c', apiKey: 'K', apiSecret: 'S', fetchImpl });
  const r = await mcp.query('hotel_inventory', 'SELECT * FROM "hotel_inventory"', { maxRows: 5000 });
  assert.equal(r.rows.length, 2);
  await mcp.query('hotel_inventory', 'SELECT * FROM "hotel_inventory"');
  assert.equal(fetchImpl.calls.filter((c) => JSON.parse(c.init.body).method === 'initialize').length, 1, 'session is reused');
});

test('RTCE MCP client: tool-level error becomes a LightningError', async () => {
  const fetchImpl = fakeFetch([
    [/mcp/, async (_u, init) => {
      const msg = JSON.parse(init.body);
      if (msg.method !== 'tools/call') return msg.id ? { body: { jsonrpc: '2.0', id: msg.id, result: {} } } : { status: 202, body: '' };
      return { body: { jsonrpc: '2.0', id: msg.id, result: { isError: true, content: [{ type: 'text', text: 'Topic connection_banks not found' }] } } };
    }],
  ]);
  const mcp = new RtceMcpClient({ endpoint: 'https://mcp.example/mcp', apiKey: 'K', apiSecret: 'S', fetchImpl });
  await assert.rejects(mcp.query('connection_banks', 'SELECT 1'), (e) => e instanceof LightningError && e.missingTable);
});

test('parseSse handles multiple events', () => {
  const out = parseSse('data: {"a":1}\n\nevent: x\ndata: {"b":2}\n\n');
  assert.deepEqual(out, [{ a: 1 }, { b: 2 }]);
});
