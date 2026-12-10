# Connection Guardian: Hold-or-Go at the SFO hub

A Confluent **Streaming Agent** decides, for every outbound flight with late connecting passengers, whether to **hold the departure** or **let it go on time and rebook those passengers before they land**. It reads the live state of the hub through **Lightning Tables** (Real-Time Context Engine) and writes its decisions back to Lightning Tables, where an ops dashboard, passenger messaging and other agents read them with millisecond lookups.

Built for Streamhouse Builders Day 2026 on the dataset in the shared cluster (`flight_status`, `flight_telemetry`, `passenger_itineraries`, `passenger_state`, `hotel_inventory`).

## Why it matters

At a hub, the hold-or-go call for an outbound flight is made under time pressure, often by gut feel, with partial data: is the inbound circling, how many people are on it, when is the next flight, are partner hotels filling up? Holding too long costs every passenger already on board and the network downstream. Not holding strands people, sometimes overnight. This app makes that call continuously, with the cost model shown, minutes before departure, and gives the controller one click to approve.

The cost model the agent applies (also coded in [`app/shared/policy.mjs`](app/shared/policy.mjs) as a deterministic guardrail):

| Item | Value |
| --- | --- |
| Minimum connection time (with gate-to-gate escort) | 30 min; under 45 min = at risk |
| Hold cap | 30 min, or 45 min when missing the flight means an overnight stay |
| Cost of holding | $170 per minute |
| Cost of a misconnected passenger | $150 handling + $15 meal voucher per started 3 h of wait + hotel if the wait is over 6 h ($399 if partners are sold out) + $120 expected churn |
| Decision | Hold length (0 or one bank's needed hold) that maximises `pax_protected × cost_per_pax − hold_min × 170` |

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
4. **Dashboard** ([`app/`](app/)): reads only Lightning Tables, over the HTTP Query API or the RTCE MCP endpoint (`LIGHTNING_TRANSPORT`). It shows the approach radar (who is holding and until when), the decision queue with each inbound bank and the agent's verdict and rationale, partner hotel inventory, a passenger lookup with the message they receive, and the agent trace for any decision. The deterministic cost model runs beside the agent as a guardrail: when they disagree the card says **REVIEW** and Approve asks for confirmation.

## Run it

Requires Node 20+. No dependencies.

### Simulation (no credentials)

```bash
npm run sim
```

Open http://localhost:8787. The simulator produces the same table rows and columns as the live pipeline: an SFO bank structure (RA1xx inbound, RA6xx outbound, 15 spokes, real block times), thunderstorm holding, hotels filling up, and a simulated agent that takes 1.5–4 s per decision. Use **Inject ATC hold** to put more arrivals into holding, and the speed selector to run the clock faster.

To run the same hub operations at **Soekarno-Hatta (CGK)** with Indonesian domestic spokes (DPS, SUB, KNO, UPG, BPN, YIA, PLM, PKU, BTH, PNK, BDJ, MDC, LOP, PDG, DJJ), choose the hub with `HUB`:

```bash
HUB=CGK npm run sim
```

The radar then draws the Indonesian coastlines and uses a scale fitted to the archipelago. Clocks and passenger messages show WIB, and the partner hotels are the ones near CGK. Hub profiles live in `HUBS` in [`app/shared/hub.mjs`](app/shared/hub.mjs) and coastlines in [`app/shared/maps.mjs`](app/shared/maps.mjs). The deployed Flink pipeline and agent prompt are written for SFO, so `HUB=CGK` is for the simulator.

### Live on Confluent Cloud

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

This streams the hub simulator into `flight_status`, `flight_telemetry`, `passenger_itineraries` and `passenger_state` through Flink `INSERT … VALUES`, sending only changed rows each minute.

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

24 tests: the cost model and guardrail, Lightning response parsing for both transports (including the Query API's 202 → poll → presigned-result flow and MCP sessions over SSE), splitting of the Flink SQL, the simulator, and live mode end to end against a fake Lightning Query API, which also checks that only Lightning-supported SQL is sent (no joins or aggregates).

## Demo script (3 minutes)

1. **The problem (30 s).** Radar: three arrivals holding over the Sierra. KPI tiles: how many connecting passengers are at risk across how many outbound flights.
2. **One decision (60 s).** Take the top card. Show the inbound banks, how many minutes each needs, and the cap. Read the verdict: hold N minutes, protected vs rebooked, net benefit, and the rationale with its numbers. Open **Agent trace**: the prompt, the four Lightning queries the agent made, and its JSON answer.
3. **The opposite call (30 s).** A card that says **DEPART ON TIME**: the needed hold is above the cap, so passengers are rebooked on the next flight and rooms are blocked at the cheapest partner hotel with space, before they land.
4. **Change the world (30 s).** Press **Inject ATC hold**. New banks go at risk, the cards say *re-assessing*, and new decisions arrive within seconds.
5. **Close the loop (30 s).** **Approve** a hold: the outbound ETD moves, the activity feed logs it. Look up a passenger to show the message they get.

## Assumptions and open items

- **Not yet run on Confluent Cloud.** The Flink SQL follows the Streaming Agents and Lightning Tables docs but has not been executed. Things to watch on the first deploy:
  - `TO_CHANGELOG` over a view carrying a `scan.startup.mode` hint
  - `AI_RUN_AGENT` fed by `TO_CHANGELOG` output
  - ``CAST(`key` AS STRING)`` on the raw-keyed topics
- **The Lightning Query API response shape is inferred** from the docs and from the RTCE `queryData` output captured from the shared cluster. The parser accepts both shapes.
- **Hotel rates and the cost constants are illustrative.** They are one frozen object in `policy.mjs`, and the same values are in the agent prompt.
- **Times are UTC**, matching the topics.

## Layout

```
flink/            Flink SQL, deployed in file order by scripts/deploy.mjs
app/shared/       cost model, view model, simulator (also loaded by the browser)
app/server/       zero-dependency HTTP server, Lightning clients, live/sim sources
app/public/       dashboard
scripts/deploy.mjs
test/
```
