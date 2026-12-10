// Configuration from environment variables, with an optional .env file at the project root.

import { readFileSync, existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

export const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..', '..');

export function loadDotEnv(path = join(ROOT, '.env')) {
  if (!existsSync(path)) return {};
  const out = {};
  for (const line of readFileSync(path, 'utf8').split(/\r?\n/)) {
    const m = line.match(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/);
    if (!m) continue;
    let v = m[2];
    if ((v.startsWith('"') && v.endsWith('"')) || (v.startsWith("'") && v.endsWith("'"))) v = v.slice(1, -1);
    else v = v.replace(/(^|\s+)#.*$/, ''); // `KEY=   # comment` is an empty value

    out[m[1]] = v;
  }
  return out;
}

export function loadConfig(env = { ...loadDotEnv(), ...process.env }) {
  const region = env.CONFLUENT_CLOUD_REGION || 'us-east-1';
  const cfg = {
    port: Number(env.PORT || 8787),
    requestedMode: (env.MODE || '').toLowerCase(),
    environmentId: env.CONFLUENT_ENV_ID || '',
    clusterId: env.CONFLUENT_CLUSTER_ID || '',
    orgId: env.CONFLUENT_ORG_ID || '',
    region,
    apiKey: env.CONFLUENT_GLOBAL_API_KEY || '',
    apiSecret: env.CONFLUENT_GLOBAL_API_SECRET || '',
    transport: (env.LIGHTNING_TRANSPORT || 'query-api').toLowerCase(),
    queryEndpoint: env.LIGHTNING_QUERY_ENDPOINT || `https://sql.${region}.aws.confluent.cloud/query/v1`,
    mcpEndpoint:
      env.RTCE_MCP_ENDPOINT ||
      (env.CONFLUENT_ORG_ID && env.CONFLUENT_ENV_ID && env.CONFLUENT_CLUSTER_ID
        ? `https://mcp.${region}.aws.confluent.cloud/mcp/v1/context-engine/organizations/${env.CONFLUENT_ORG_ID}/environments/${env.CONFLUENT_ENV_ID}/kafka-clusters/${env.CONFLUENT_CLUSTER_ID}`
        : ''),
    refreshMs: Number(env.REFRESH_MS || 3000),
    simSpeed: Number(env.SIM_SPEED || 1),
    hub: String(env.HUB || '').toUpperCase(),
    kafkaRest: {
      endpoint: (env.KAFKA_REST_ENDPOINT || '').replace(/\/+$/, ''),
      apiKey: env.KAFKA_API_KEY || '',
      apiSecret: env.KAFKA_API_SECRET || '',
      topic: env.OPS_ACTIONS_TOPIC || 'ops_actions',
    },
  };
  const hasKey = Boolean(cfg.apiKey && cfg.apiSecret);
  const liveReady =
    hasKey && (cfg.transport === 'mcp' ? Boolean(cfg.mcpEndpoint) : Boolean(cfg.environmentId && cfg.clusterId));
  cfg.mode = cfg.requestedMode === 'sim' ? 'sim' : cfg.requestedMode === 'live' ? 'live' : liveReady ? 'live' : 'sim';
  cfg.liveReady = liveReady;
  // The simulator defaults to Soekarno-Hatta. Live mode defaults to SFO: the Flink pipeline and the
  // agent prompt are written for the SFO hub in the shared cluster's flight data.
  cfg.hub ||= cfg.mode === 'live' ? 'SFO' : 'CGK';
  return cfg;
}
