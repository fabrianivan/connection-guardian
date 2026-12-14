# Connection Guardian: Hold-or-Go at Soekarno-Hatta (CGK)

A Confluent **Streaming Agent** decides, for every outbound flight with late connecting passengers, whether to **hold the departure** or **let it go on time and rebook those passengers before they land**. It reads the live state of the hub through **Lightning Tables** (Real-Time Context Engine) and writes its decisions back to Lightning Tables, where an ops dashboard, passenger messaging and other agents read them with millisecond lookups.

Here it runs at Jakarta's **Soekarno-Hatta International Airport (CGK)** with 15 domestic spokes across the archipelago: Denpasar, Surabaya, Medan, Makassar, Balikpapan, Yogyakarta, Palembang, Pekanbaru, Batam, Pontianak, Banjarmasin, Manado, Lombok, Padang and Jayapura.

**Live demo: https://connection-guardian.vercel.app** (the hub simulator runs in your browser; pick another airport in the header: CGK Jakarta, DPS Bali, UPG Makassar, KNO Medan or SFO San Francisco)

![The dashboard at CGK during a thunderstorm: two arrivals holding on the approach radar, the decision queue with the agent's verdict and rationale, and the Impact today panel comparing the agent with never and always holding](docs/screenshots/dashboard.png)

Built for Streamhouse Builders Day 2026. The dataset in the shared cluster (`flight_status`, `flight_telemetry`, `passenger_itineraries`, `passenger_state`, `hotel_inventory`) is built around an SFO hub, so the Confluent Cloud pipeline runs on SFO data. The same pipeline, cost model and dashboard run at CGK in the simulator and the hosted demo.

## Why it matters

At a hub, the hold-or-go call for an outbound flight is made under time pressure, often by gut feel, with partial data: is the inbound circling, how many people are on it, when is the next flight, are partner hotels filling up? Holding too long costs every passenger already on board and the network downstream. Not holding strands people, sometimes overnight.

At CGK the stakes are uneven. A missed connection to Surabaya means a short wait, but a missed connection to Jayapura or Manado can mean the next departure is hours away, or tomorrow, and a night at a hotel near the airport. Thunderstorms over the Java Sea can put arrivals into holding just as a bank of connections is due. Connection Guardian makes that call continuously, with the cost model shown, minutes before departure, and gives the controller one click to approve.

The cost model the agent applies (also coded in [`app/shared/policy.mjs`](app/shared/policy.mjs) as a deterministic guardrail):

| Item | Value |
| --- | --- |
| Minimum connection time (with gate-to-gate escort) | 30 min; under 45 min = at risk |
| Hold cap | 30 min, or 45 min when missing the flight means an overnight stay |
| Cost of holding | $170 per minute |
| Cost of a misconnected passenger | $150 handling + $15 meal voucher per started 3 h of wait + hotel if the wait is over 6 h ($399 if partners are sold out) + $120 expected churn |
| Partial hold | A hold up to 8 min shorter than a bank needs, with a fast-track escort: half of those passengers still make it (they hear `FAST_TRACK`: rushed to the gate, with a seat kept on the next flight) |
| Knock-on | $90 per hold minute beyond the aircraft's turnaround buffer (`turn_buffer_min`, default 20), plus a $2,500 crew swap past 40 min |
| Decision | Hold length (0, one bank's needed hold, or that minus the sprint) that maximises `pax_protected × cost_per_pax − hold_cost` |

## How it uses Confluent Intelligence

```mermaid
flowchart LR
  subgraph Kafka topics
    FS[flight_status]
    FT[flight_telemetry]
    PI[passenger_itineraries]
    PS[passenger_state]
    HI[hotel_inventory]
  end
  DG["Datagen Source connector<br/>partner-hotel-availability"] --> PHF[partner_hotel_feed] -->|Flink| HI
  FS & PI --> CB["connection_banks<br/>(Flink SQL join, upsert)"]
  CB -->|"each bank change<br/>TO_CHANGELOG"| AG{{"hold_or_go_agent<br/>Streaming Agent<br/>AI_RUN_AGENT"}}
  AG <-->|"MCP tool: queryData"| RTCE[("Real-Time Context Engine<br/>Lightning Tables")]
  FS & FT & HI & CB -.Lightning.-> RTCE
  AG --> HD[hold_decisions]
  AG --> EV[agent_events]
  HD & PS --> PO[passenger_outcomes]
  HD --> KP[hub_kpis]
  HD & PO & KP & EV -.Lightning.-> Q[("Lightning Query API")]
  Q --> UI["Ops dashboard<br/>approve / override"]
```

0. **Partner hotel feed** ([`connectors/partner-hotel-datagen.json`](connectors/partner-hotel-datagen.json), [`flink/seed/02_hotel_feed.sql`](flink/seed/02_hotel_feed.sql)): a fully managed **Datagen Source connector** stands in for the partner hotels' availability feed. Flink turns it into `hotel_inventory` with the contracted rate per hotel. The agent reads that table when a misconnect means an overnight stay.
1. **`connection_banks`** ([`flink/02_connection_banks.sql`](flink/02_connection_banks.sql)): Flink joins itineraries with both legs' flight status into one row per (outbound, inbound) group of at-risk connecting passengers, with `connection_min` and `hold_needed_min`. It is an upsert table, so an unchanged recomputation is dropped instead of re-triggering the model.
2. **`hold_or_go_agent`** ([`flink/03_streaming_agent.sql`](flink/03_streaming_agent.sql)): `CREATE AGENT … USING TOOLS hub_context`. The tool is the Real-Time Context Engine's MCP server (`CREATE CONNECTION … type mcp_server`), so on each trigger the agent itself queries Lightning Tables: every bank for that outbound, telemetry for each inbound (a holding aircraft lands no earlier than `hold_ends_at` + 25 min, not at its stale ETA), the next flight to the same destination, and hotel availability. `AI_RUN_AGENT` runs it per bank change; every step is logged to `agent_events`.
3. **`hold_decisions`**, **`passenger_outcomes`**, **`hub_kpis`** ([`04`](flink/04_passenger_outcomes.sql), [`05`](flink/05_hub_kpis.sql)): structured output, per-passenger outcome and message, hub totals. All Lightning-enabled.
4. **Dashboard** ([`app/`](app/)): reads only Lightning Tables, over the HTTP Query API or the RTCE MCP endpoint (`LIGHTNING_TRANSPORT`). It shows the approach radar (who is holding and until when), the decision queue with each inbound bank and the agent's verdict and rationale, partner hotel inventory, a passenger lookup with the message they receive, and the agent trace for any decision. The deterministic cost model runs beside the agent as a guardrail: when they disagree the card says **REVIEW** and Approve asks for confirmation. Each card also charts the net benefit of every hold length the cost model weighed (partial holds striped).
   - **What-if**: sliders for hold cost, hold cap, churn, knock-on and sprint success re-run the cost model on the queue (`/api/state?whatif={...}`, per viewer). The agent keeps its own policy, so cards it now disagrees with show REVIEW.
   - **On phones**: the title row and a section bar stay on screen (jump to any panel; the hub clock and a dot while decisions wait for review), the simulator controls scroll away, the decision queue comes first, and an arrow takes you back to the top. In simulation the header shows a blinking “live” next to the Simulation badge.
   - **Decision log**: every approve/override with the agent's and the cost model's verdicts, the guardrail reasons and the controller's note (`/api/audit`), the agent's agreement rate, and a CSV download.
   - **Impact today**: passengers protected and net cost of the agent's plan next to two baselines, *never hold* (the $0 line) and *always hold* (every outbound waits for its slowest bank), with a running chart over the day's departures. Flights still to depart are dashed; hover for the totals after any flight. An override counts as never holding that flight. The ledger keeps 24 hours ([`app/shared/impact.mjs`](app/shared/impact.mjs)).
   - **Faster review**: **Approve N agreed** approves, after one confirmation, every open decision the cost model agrees with (`POST /api/action/bulk`). The server checks each flight again, so cards that need review, are still being decided, or were already decided are skipped and listed. On a keyboard: J/K move through the queue, Enter opens a card, A approves, O overrides, T opens the agent trace, 1–4 pick a filter, ? lists the keys.
   - **Deadlines**: a decision that waits for the controller (a hold, or a REVIEW) shows how long is left to act, up to 10 minutes before the outbound's departure; under 5 minutes it turns amber, then red. **Alerts** (off by default, remembered per browser) chime once per flight when it enters the last 5 minutes and, while the tab is in the background, show a browser notification.

## Screenshots

<table>
  <tr>
    <td width="50%" valign="top"><img src="docs/screenshots/scenarios.png" alt="The disruption menu beside Inject ATC hold: ATC hold, Thunderstorm, Ground stop and Gate change"><br><sub><b>Disruption scenarios</b>: the arrow beside Inject ATC hold</sub></td>
    <td width="50%" valign="top"><img src="docs/screenshots/impact.png" alt="Impact today: agent plan, always hold and never hold, with a running chart and a tooltip showing the totals after one flight"><br><sub><b>Impact today</b>: the agent against never holding and always holding</sub></td>
  </tr>
  <tr>
    <td colspan="2" align="center"><img src="docs/screenshots/review-queue.png" width="640" alt="The decision queue filtered to holds, each waiting card showing minutes left to decide, with Approve 31 agreed, Alerts and Shortcuts above"><br><sub><b>Faster review</b>: time left to decide on each waiting card, one click to approve everything the cost model agrees with, alerts and keyboard shortcuts</sub></td>
  </tr>
</table>

On a phone the title row and the section bar stay on screen, and the decision queue comes first:

<p>
  <img src="docs/screenshots/phone.png" width="300" alt="The dashboard on a phone: title row, simulator row, section bar, KPI tiles and the decision queue">
  &nbsp;
  <img src="docs/screenshots/phone-impact.png" width="300" alt="The Impact today panel on a phone, reached from the section bar">
</p>

## Run it

Requires Node 20+. No dependencies.

### Hosted demo (Vercel)

https://connection-guardian.vercel.app is a static build of the dashboard. There is no server and no Confluent credential behind it: the browser runs the same hub simulator the Node server uses in simulation mode, behind the same `/api/*` calls ([`app/public/local-api.js`](app/public/local-api.js)). The airport switcher in the header, or `?hub=DPS` in the URL, restarts the simulator for another hub.

To build it yourself, or to deploy your own copy:

```bash
npm run build:static
```

```bash
npx vercel deploy --prod
```

`build:static` writes `dist/` for the hub in `HUB` (default `CGK`). [`vercel.json`](vercel.json) runs the same build on Vercel, and [`.vercelignore`](.vercelignore) keeps `.env` and everything the build doesn't need out of the upload.

### Simulation (no credentials)

```bash
npm run sim
```

Open http://localhost:8787. The simulator produces the same table rows and columns as the live pipeline, here for CGK:

- **Bank structure:** RA1xx inbound and RA6xx outbound across the 15 domestic spokes, with typical block times (60 min to Palembang, 315 min to Jayapura).
- **Weather:** thunderstorms over the Java Sea put arrivals into holding.
- **Hotels:** partner hotels near the airport fill up: FM7 Resort Hotel Jakarta, Swiss-Belinn Airport Jakarta, and Orchardz Hotel Bandara, which starts sold out.
- **Agent:** a simulated agent takes 1.5–4 s per decision.
- **Local time:** clocks and passenger messages show WIB.
- **Radar:** draws the Indonesian coastlines on a scale fitted to the archipelago.

Use **Inject ATC hold** to put more arrivals into holding, and the speed selector to run the clock faster. The arrow next to it opens more disruptions (`POST /api/sim/scenario {"name": …}`):

- **ATC hold**: three arrivals hold for 30–70 minutes.
- **Thunderstorm**: up to five arrivals within 50 minutes of the hub hold for 35–85 minutes.
- **Ground stop**: up to five flights to the hub that have not left their origin wait 30–60 minutes there.
- **Gate change**: the two busiest departures with tight connections (45–67 minutes) move to a far pier, so every connection to them needs 12 more minutes of walking.

Outside the busy part of the daily bank (about 06:00–21:00 WIB) the simulated clock starts three hours into the next bank, so there is always traffic.

**Airport switcher.** The dropdown under the title switches between five hubs: CGK Jakarta, DPS Bali, UPG Makassar, KNO Medan and SFO San Francisco. Each hub has its own spokes, block times, partner hotels and local clock (WIB, WITA or UTC). The server runs one simulator per hub, started the first time the dashboard asks for it (`/api/state?hub=DPS`), so approvals stay with their hub. In live mode the switcher shows the one hub the Confluent pipeline computes and is locked.

To start on another hub, such as the SFO hub of the shared dataset:

```bash
HUB=SFO npm run sim
```

Hub profiles live in `HUBS` in [`app/shared/hub.mjs`](app/shared/hub.mjs) and coastlines in [`app/shared/maps.mjs`](app/shared/maps.mjs). The Indonesian hubs' block times follow the CGK schedule's minutes per nautical mile, and they share the archipelago's coastlines.

### Live on Confluent Cloud

The Flink pipeline and the agent prompt are written for the SFO hub in the shared cluster's data, so live mode defaults to `HUB=SFO`.

1. Log in and pick the environment and cluster that hold the airline topics:

   ```bash
   confluent login
   ```

2. Copy `.env.example` to `.env` and fill in the org, environment, cluster, region, a Global API key, and the Flink compute pool.
3. Preview the statements (secrets masked), then deploy:

   ```bash
   npm run deploy:dry
   ```

   ```bash
   npm run deploy
   ```

   This creates the model, MCP connection, tool and agent, starts the four long-running `INSERT` statements, and enables Lightning on `connection_banks`, `hold_decisions`, `passenger_outcomes`, `hub_kpis` and `agent_events` (`confluent rtce rtce-topic create`). Statements already running are left alone, so it is safe to re-run. `--only=flink` or `--only=lightning` runs one half.
4. Start the dashboard against the live tables:

   ```bash
   npm start
   ```

   The header badge shows `Live` and when the data was last refreshed. Until the agent's tables exist, the dashboard falls back to `passenger_state` for the at-risk view and marks the missing pipeline stages.

Optional: set `KAFKA_REST_*` to publish each controller approval or override to an `ops_actions` topic.

### Live on your own, empty Confluent Cloud account

When the cluster doesn't already carry the airline topics, four commands set everything up. They use the trial credit, and every resource is named `connection-guardian`:

```bash
npm run provision -- --environment env-xxxxxx
```

This creates a Basic Kafka cluster and a Flink compute pool on AWS us-east-1, plus a Global API key, and writes `.env`.

```bash
npm run seed
```

This creates the Datagen connector, the source tables ([`flink/seed/01_sources.sql`](flink/seed/01_sources.sql)) and the hotel feed, and enables Lightning on the source topics.

```bash
npm run feed -- --minutes 60
```

This streams the hub simulator into `flight_status`, `flight_telemetry`, `passenger_itineraries` and `passenger_state` through the Kafka REST API, as Avro in the Schema Registry wire format. It sends only changed rows, every 10 s.

```bash
npm run deploy
```

To remove everything, including the cluster, compute pool, connector and keys:

```bash
npm run teardown -- --yes --infra
```

### Tests

```bash
npm test
```

44 tests:

- the cost model and guardrail
- Lightning response parsing for both transports, including the Query API's 202 → poll → presigned-result flow and MCP sessions over SSE
- splitting of the Flink SQL, and teardown matching deploy
- the feeder's Avro encoding
- the simulator at every hub, including the CGK spokes, WIB messages and radar, and traffic at every hour
- the airport switcher: complete hub profiles, and the server's per-hub simulators and approvals
- the static build and the browser API behind the hosted demo
- the disruption scenarios, decision deadlines, bulk approval and the impact ledger, on the server and in the browser API
- live mode end to end against a fake Lightning Query API, which also checks that only Lightning-supported SQL is sent (no joins or aggregates)

## Demo script (3 minutes)

1. **The problem (30 s).** Radar over Java: three arrivals holding in thunderstorms over the Java Sea. KPI tiles: how many connecting passengers are at risk across how many outbound flights.
2. **One decision (60 s).** Take the top card. Show the inbound banks, how many minutes each needs, and the cap. Read the verdict: hold N minutes, protected vs rebooked, net benefit, and the rationale with its numbers. Open **Agent trace**: the prompt, the four Lightning queries the agent made, and its JSON answer.
3. **The opposite call (30 s).** A card that says **DEPART ON TIME**: the needed hold is above the cap, so passengers are rebooked on the next flight to the same city. When the wait is over 6 h, rooms are blocked at the cheapest partner hotel near CGK with space (Orchardz Hotel Bandara is sold out), before they land.
4. **Change the world (30 s).** Press **Inject ATC hold**, or pick **Thunderstorm** from the arrow beside it. New banks go at risk, the cards say *re-assessing*, and new decisions arrive within seconds.
5. **Close the loop (30 s).** **Approve** a hold: the outbound ETD moves, and the activity feed logs it. Look up a passenger to show the message they get, with times in WIB.

## Status and assumptions

- **Ran end to end on Confluent Cloud** on a fresh trial account (AWS us-east-1) with the SFO data:
  - the Datagen connector and all five long-running Flink statements
  - Lightning on the agent's tables
  - the dashboard reading live decisions over the Lightning Query API
  - Stream Lineage tracing `flight_status` and `passenger_itineraries` through `connection_banks` and `hold_decisions` to `passenger_outcomes` and `hub_kpis`

  The first deploy turned up one fix: Flink on Confluent Cloud rejects a correlated `CROSS JOIN LATERAL` subquery, so `connection_banks` computes `connection_min` in a derived table.
- **CGK runs in the simulator and the hosted demo.** Running it live means feeding CGK flights and deploying the pipeline with the hub and the agent prompt changed from SFO.
- **The block times, hotel rates and cost constants are illustrative.** The cost constants are one frozen object in `policy.mjs`, and the same values are in the agent prompt.
- **Times.** The topics are in UTC. The dashboard shows the hub's local time: WIB at CGK.

## Layout

```
flink/              Flink SQL, deployed in file order by scripts/deploy.mjs
app/shared/         cost model, view model, hub profiles, simulator (Node and browser)
app/server/         zero-dependency HTTP server, Lightning clients, live source
app/public/         dashboard, plus local-api.js for the static build
scripts/            provision, seed, feed, deploy, teardown, build-static
vercel.json         static build for the hosted demo
test/
```
