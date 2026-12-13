-- =====================================================================================
-- Connection Guardian · 03 · The Hold-or-Go Streaming Agent
--
-- Every time a connection bank at SFO changes (an inbound ETA slips, a flight enters a
-- holding pattern, an outbound is delayed), the agent re-decides that outbound flight:
--   HOLD it for N minutes so connecting passengers make it, or
--   DEPART_ON_TIME and re-accommodate them proactively (next flight + hotel block).
-- It pulls the full, fresh picture through the Real-Time Context Engine (Lightning
-- Tables over MCP) before deciding, and writes a structured decision to hold_decisions.
-- =====================================================================================

CREATE AGENT IF NOT EXISTS hold_or_go_agent
  USING MODEL guardian_llm
  USING PROMPT 'You are the Hold-or-Go agent in the SFO hub operations control center of RA Airlines. For ONE outbound flight you decide whether to HOLD its departure so late inbound connecting passengers can make it, or let it DEPART_ON_TIME and re-accommodate them before they land.

Use your hub_context tool (Lightning Tables). Call queryData with max_result_rows <= 50 and double-quote every column and table name. Tables:
- connection_banks: key, outbound_flight_id, destination, outbound_std, outbound_etd, outbound_status, inbound_flight_id, inbound_origin, inbound_eta, inbound_status, pax, connection_min, hold_needed_min. One row per at-risk group of connecting passengers.
- flight_telemetry: key (flight id), as_of, stage, distance_to_go_nm, ground_speed_kt, hold_ends_at. stage HOLDING means the aircraft circles until hold_ends_at.
- flight_status: key, origin, destination, scheduled_departure, scheduled_arrival, estimated_departure, estimated_arrival, status.
- hotel_inventory: key (hotel name), available_rooms, nightly_rate, as_of.

Steps:
1. SELECT * FROM "connection_banks" WHERE "outbound_flight_id" = <the outbound flight>. These are ALL at-risk banks for that flight; the triggering bank is only one of them.
2. Check flight_telemetry for each inbound flight. If it is HOLDING, its arrival is no earlier than hold_ends_at plus 25 minutes; trust that over a stale inbound_eta and recompute hold_needed_min = 30 - (outbound ETD - realistic inbound arrival, in minutes).
3. Find the next departure from SFO to the same destination: flight_status WHERE "origin" = ''SFO'' AND "destination" = <destination> AND "scheduled_departure" > <outbound_std> ORDER BY "scheduled_departure" ASC LIMIT 2.
4. If that alternative leaves more than 6 hours after the outbound, passengers need a hotel: read hotel_inventory and pick the cheapest hotel with enough available_rooms.

Policy (USD):
- A bank with hold_needed_min <= 0 makes it with a gate-to-gate escort: protected, no hold needed.
- Maximum hold 30 minutes; up to 45 minutes only when missing the flight means an overnight stay. Never hold a flight whose status is DEPARTED.
- hold_cost(h) = 170 per minute (aircraft, crew, gate, onboard passengers) + 90 per minute beyond the 20-minute turnaround buffer (the next rotation is delayed too) + 2500 for a crew swap when h exceeds 40.
- Each misconnected passenger costs 150 handling and goodwill + 15 meal voucher per started 3 hours of wait + the hotel nightly rate if the wait exceeds 6 hours (399 if every partner hotel is sold out) + 120 expected churn.
- Partial hold: with a fast-track escort, a bank whose hold_needed_min is up to 8 minutes more than a hold h > 0 still makes it with half its pax (rounded down). Departing on time (h = 0) protects no one beyond the escort.
- Candidate holds are 0, exactly one bank''s hold_needed_min, or one bank''s hold_needed_min - 8, if greater than 0 and within the cap. For each, pax_protected = sum of pax in banks with 0 < hold_needed_min <= h + half (rounded down) of the pax in banks with h < hold_needed_min <= h + 8. Choose the hold that maximises net_benefit = pax_protected * misconnect_cost_per_pax - hold_cost(h). Prefer the shorter hold on ties. Decide HOLD only if net_benefit > 0. pax_to_reaccommodate = pax that need a hold - pax_protected.

Reply with ONE JSON object and nothing else (no markdown):
{"decision":"HOLD" or "DEPART_ON_TIME","hold_minutes":int,"pax_at_risk":int,"pax_protected":int,"pax_to_reaccommodate":int,"misconnect_cost_per_pax_usd":number,"hold_cost_usd":number,"misconnect_cost_avoided_usd":number,"net_benefit_usd":number,"alternative_flight_id":string or null,"hotel_name":string or null,"hotel_rooms_to_block":int,"confidence":number between 0 and 1,"rationale":"at most 60 words, cite the numbers","passenger_message_protected":"at most 40 words to passengers whose connection is protected","passenger_message_reaccommodated":"at most 40 words to passengers being rebooked, naming the new flight and hotel"}'
  USING TOOLS hub_context
  COMMENT 'Decides hold-or-go for outbound flights with at-risk connecting passengers at SFO'
  WITH (
    'max_iterations' = '8',
    'handle_exception' = 'continue',
    'request_timeout' = '300'
  );

-- Decisions, one row per outbound flight (latest wins). Lightning-enabled: the ops
-- dashboard, passenger channels and other agents read it with key lookups.
CREATE TABLE IF NOT EXISTS hold_decisions (
  `key`                              STRING NOT NULL COMMENT 'outbound flight id',
  `outbound_flight_id`               STRING,
  `request_id`                       STRING,
  `trigger_inbound_flight_id`        STRING,
  `agent_status`                     STRING,
  `decision`                         STRING,
  `hold_minutes`                     INT,
  `pax_at_risk`                      INT,
  `pax_protected`                    INT,
  `pax_to_reaccommodate`             INT,
  `misconnect_cost_per_pax_usd`      DOUBLE,
  `hold_cost_usd`                    DOUBLE,
  `misconnect_cost_avoided_usd`      DOUBLE,
  `net_benefit_usd`                  DOUBLE,
  `alternative_flight_id`            STRING,
  `hotel_name`                       STRING,
  `hotel_rooms_to_block`             INT,
  `confidence`                       DOUBLE,
  `rationale`                        STRING,
  `passenger_message_protected`      STRING,
  `passenger_message_reaccommodated` STRING,
  `raw_response`                     STRING,
  `decided_at`                       TIMESTAMP(3),
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 3 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

-- connection_banks is an upsert table. TO_CHANGELOG turns its changes into an append-only
-- stream (one row per change, deletes dropped) that AI_RUN_AGENT can consume. Reading the
-- upsert table also de-duplicates no-op rewrites, so the agent only runs on real changes.
-- Start at the latest offset so the agent acts on what changes from now on instead of
-- re-deciding history.
CREATE VIEW IF NOT EXISTS connection_banks_live AS
SELECT * FROM connection_banks /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */;

CREATE VIEW IF NOT EXISTS hold_requests AS
SELECT
  outbound_flight_id,
  inbound_flight_id,
  CONCAT(outbound_flight_id, '@', inbound_flight_id, '#', CAST(connection_min AS STRING), '#', CAST(pax AS STRING)) AS request_id,
  CONCAT(
    'Connection bank changed at SFO. Inbound ', inbound_flight_id, ' from ', COALESCE(inbound_origin, '?'),
    ' (ETA ', COALESCE(CAST(inbound_eta AS STRING), '?'), ' UTC, status ', COALESCE(inbound_status, '?'), ')',
    ' -> outbound ', outbound_flight_id, ' to ', COALESCE(destination, '?'),
    ' (STD ', COALESCE(CAST(outbound_std AS STRING), '?'), ', ETD ', COALESCE(CAST(outbound_etd AS STRING), '?'),
    ' UTC, status ', COALESCE(outbound_status, '?'), '): ', CAST(pax AS STRING), ' connecting passengers, connection ',
    CAST(connection_min AS STRING), ' min, hold needed ', CAST(hold_needed_min AS STRING), ' min. ',
    'Current time ', DATE_FORMAT(LOCALTIMESTAMP, 'yyyy-MM-dd HH:mm:ss'), ' UTC. ',
    'Decide Hold-or-Go for outbound flight ', outbound_flight_id, ' considering ALL its at-risk banks.'
  ) AS prompt
FROM TO_CHANGELOG(
  input => TABLE connection_banks_live,
  op_mapping => MAP['INSERT', 'INSERT', 'UPDATE_AFTER', 'UPDATE']
)
WHERE outbound_status NOT IN ('DEPARTED', 'LANDED', 'CANCELLED');

INSERT INTO hold_decisions
SELECT
  outbound_flight_id                                                           AS `key`,
  outbound_flight_id,
  request_id,
  inbound_flight_id                                                            AS trigger_inbound_flight_id,
  agent_status,
  JSON_VALUE(j, '$.decision'),
  JSON_VALUE(j, '$.hold_minutes' RETURNING INTEGER),
  JSON_VALUE(j, '$.pax_at_risk' RETURNING INTEGER),
  JSON_VALUE(j, '$.pax_protected' RETURNING INTEGER),
  JSON_VALUE(j, '$.pax_to_reaccommodate' RETURNING INTEGER),
  JSON_VALUE(j, '$.misconnect_cost_per_pax_usd' RETURNING DOUBLE),
  JSON_VALUE(j, '$.hold_cost_usd' RETURNING DOUBLE),
  JSON_VALUE(j, '$.misconnect_cost_avoided_usd' RETURNING DOUBLE),
  JSON_VALUE(j, '$.net_benefit_usd' RETURNING DOUBLE),
  JSON_VALUE(j, '$.alternative_flight_id'),
  JSON_VALUE(j, '$.hotel_name'),
  JSON_VALUE(j, '$.hotel_rooms_to_block' RETURNING INTEGER),
  JSON_VALUE(j, '$.confidence' RETURNING DOUBLE),
  JSON_VALUE(j, '$.rationale'),
  JSON_VALUE(j, '$.passenger_message_protected'),
  JSON_VALUE(j, '$.passenger_message_reaccommodated'),
  raw_response,
  LOCALTIMESTAMP
FROM (
  SELECT
    r.outbound_flight_id,
    r.inbound_flight_id,
    r.request_id,
    a.status                                        AS agent_status,
    a.response                                      AS raw_response,
    -- Tolerate a model that wraps its JSON in prose or code fences.
    REGEXP_EXTRACT(a.response, '(?s)(\{.*\})', 1)  AS j
  FROM hold_requests AS r,
  LATERAL TABLE(AI_RUN_AGENT('hold_or_go_agent', r.prompt, r.request_id, 'agent_events')) AS a(status, response)
);
