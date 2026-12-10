// Renders the CREATE TABLE statements in flink/ as a highlighted HTML page (submission/schema.html),
// which is screenshotted for the hackathon form's schema field.
import { readFileSync, readdirSync, writeFileSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { splitSql } from './deploy.mjs';
import { ROOT } from '../app/server/config.mjs';

const ROLE = {
  connection_banks: ['Flink SQL join', 'One row per (outbound, inbound) group of at-risk connecting passengers. Each change triggers the agent.'],
  hold_decisions: ['Streaming Agent output', 'hold_or_go_agent writes one decision per outbound flight: HOLD n min or DEPART_ON_TIME + rebooking.'],
  passenger_outcomes: ['Flink SQL join', 'Per-passenger outcome and the message they receive.'],
  hub_kpis: ['Flink SQL aggregate', 'Hub totals for the ops dashboard.'],
  agent_events: ['AI_RUN_AGENT log', 'Every prompt, tool call and model response of the agent.'],
};
const ORDER = ['connection_banks', 'hold_decisions', 'passenger_outcomes', 'hub_kpis', 'agent_events'];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const KW = /\b(CREATE|TABLE|IF|NOT|EXISTS|NULL|COMMENT|PRIMARY|KEY|ENFORCED|DISTRIBUTED|BY|INTO|BUCKETS|WITH)\b/;
const TYPE = /\b(STRING|INT|BIGINT|DOUBLE|BOOLEAN|TIMESTAMP(?:\(\d\))?)\b/;
function highlight(sql) {
  const re = /('(?:[^']|'')*')|(`[^`]+`)|(--[^\n]*)|\b(CREATE|TABLE|IF|NOT|EXISTS|NULL|COMMENT|PRIMARY|KEY|ENFORCED|DISTRIBUTED|BY|INTO|BUCKETS|WITH)\b|\b(STRING|INT|BIGINT|DOUBLE|BOOLEAN|TIMESTAMP(?:\(\d\))?)\b/g;
  let out = '';
  let last = 0;
  for (const m of sql.matchAll(re)) {
    out += esc(sql.slice(last, m.index));
    const [tok, str, ident, cmt, kw, type] = m;
    const cls = str ? 'str' : ident ? 'id' : cmt ? 'cmt' : kw ? 'kw' : type ? 'ty' : '';
    out += `<span class="${cls}">${esc(tok)}</span>`;
    last = m.index + tok.length;
  }
  return out + esc(sql.slice(last));
}
void KW; void TYPE;

const tables = new Map();
for (const f of readdirSync(join(ROOT, 'flink')).filter((x) => x.endsWith('.sql')).sort()) {
  for (const st of splitSql(readFileSync(join(ROOT, 'flink', f), 'utf8'))) {
    const m = st.match(/^CREATE TABLE IF NOT EXISTS (\w+)/i);
    if (m) tables.set(m[1], { file: f, sql: `${st};` });
  }
}

const cards = ORDER.filter((t) => tables.has(t)).map((t) => {
  const { file, sql } = tables.get(t);
  const [kind, note] = ROLE[t];
  return `<section class="card">
  <header><h2>${t}</h2><span class="pill">${kind}</span><span class="pill lt">Lightning Table</span></header>
  <p>${esc(note)} <span class="file">flink/${file}</span></p>
  <pre>${highlight(sql)}</pre>
</section>`;
});

const html = `<!DOCTYPE html><html><head><meta charset="utf-8"><title>Connection Guardian · schema</title><style>
*{box-sizing:border-box}
body{margin:0;background:#0b1220;color:#d7e1f0;font:14px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;padding:28px 32px 32px}
h1{margin:0;font-size:24px;color:#fff}
.sub{color:#8ea0bb;margin:4px 0 16px}
.flow{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 20px;font:12.5px ui-monospace,SFMono-Regular,Menlo,monospace;color:#8ea0bb}
.flow b{color:#d7e1f0;background:#131d31;border:1px solid #24324d;border-radius:6px;padding:3px 8px;font-weight:600}
.flow b.agent{border-color:#7c5cff;color:#cfc2ff}
.grid{columns:3;column-gap:18px}
.card{break-inside:avoid;background:#111a2c;border:1px solid #22304a;border-radius:10px;padding:14px 16px 6px;margin:0 0 18px}
.card header{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
h2{margin:0 6px 0 0;font:600 17px ui-monospace,SFMono-Regular,Menlo,monospace;color:#38d3f2}
.pill{font-size:11px;padding:2px 8px;border-radius:999px;background:#1c2942;color:#a9b8cf}
.pill.lt{background:#173327;color:#5fe3a1}
.card p{margin:8px 0 6px;color:#9fb0c8;font-size:12.5px}
.file{color:#6c7d97;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11.5px}
pre{margin:0 0 8px;font:12px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace;white-space:pre-wrap;color:#c9d4e5}
.kw{color:#c792ea}.ty{color:#f5b84b}.id{color:#82cfff}.str{color:#9be08a}.cmt{color:#64748b}
</style></head><body>
<h1>Connection Guardian · Hold-or-Go at the SFO hub</h1>
<div class="sub">Flink SQL table schema on Confluent Cloud: the tables the pipeline and the Streaming Agent write. All are Lightning-enabled; the ops dashboard and the agent read them through Lightning Tables.</div>
<div class="flow"><b>flight_status</b>+<b>passenger_itineraries</b>→<b>connection_banks</b>→<b class="agent">hold_or_go_agent · Streaming Agent + RTCE tool</b>→<b>hold_decisions</b>→<b>passenger_outcomes</b>·<b>hub_kpis</b>·<b>agent_events</b></div>
<div class="grid">
${cards.join('\n')}
</div>
</body></html>`;

mkdirSync(join(ROOT, 'submission'), { recursive: true });
writeFileSync(join(ROOT, 'submission', 'schema.html'), html);
console.log(`wrote submission/schema.html with ${cards.length} tables`);
