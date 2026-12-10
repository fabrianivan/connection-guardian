-- 01_model_tools.sql
CREATE MODEL IF NOT EXISTS guardian_llm
  INPUT (prompt STRING)
  OUTPUT (response STRING)
  COMMENT 'LLM behind the Hold-or-Go streaming agent'
  WITH (
    'provider' = 'confluent',
    'task' = 'text_generation',
    'confluent.model' = '${GUARDIAN_MODEL}'
  );

-- 01_model_tools.sql
CREATE CONNECTION IF NOT EXISTS rtce_mcp
  COMMENT 'Real-Time Context Engine (Lightning Tables over MCP) for the SFO hub cluster'
  WITH (
    'type' = 'mcp_server',
    'endpoint' = '${RTCE_MCP_ENDPOINT}',
    'username' = '${CONFLUENT_GLOBAL_API_KEY}',
    'password' = '${CONFLUENT_GLOBAL_API_SECRET}',
    'transport-type' = 'STREAMABLE_HTTP'
  );

-- 01_model_tools.sql
CREATE TOOL IF NOT EXISTS hub_context
  USING CONNECTION rtce_mcp
  COMMENT 'Live SFO hub context served from Lightning Tables: flights, telemetry, passengers, hotels'
  WITH (
    'type' = 'mcp',
    'allowed_tools' = 'listTopics,getMetadata,queryData',
    'request_timeout' = '30'
  );

-- 02_connection_banks.sql
CREATE VIEW IF NOT EXISTS bank_sizes AS
SELECT
  `inbound_flight_id`,
  `connecting_flight_id` AS outbound_flight_id,
  COUNT(*)               AS pax
FROM `passenger_itineraries`
WHERE `connecting_flight_id` IS NOT NULL
GROUP BY `inbound_flight_id`, `connecting_flight_id`;

-- 02_connection_banks.sql
INSERT INTO connection_banks
SELECT
  CONCAT(outbound_flight_id, '|', inbound_flight_id) AS `key`,
  outbound_flight_id, destination, outbound_std, outbound_etd, outbound_status,
  inbound_flight_id, inbound_origin, inbound_eta, inbound_status,
  pax,
  connection_min,
  30 - connection_min                                AS hold_needed_min
FROM (
  SELECT
    b.outbound_flight_id,
    o.`destination`,
    o.`scheduled_departure`   AS outbound_std,
    o.`estimated_departure`   AS outbound_etd,
    o.`status`                AS outbound_status,
    o.`origin`                AS outbound_origin,
    b.inbound_flight_id,
    i.`origin`                AS inbound_origin,
    i.`estimated_arrival`     AS inbound_eta,
    i.`status`                AS inbound_status,
    b.pax,
    
    CAST(FLOOR(CAST(TIMESTAMPDIFF(MINUTE, i.`estimated_arrival`,
                                  COALESCE(o.`estimated_departure`, o.`scheduled_departure`)) AS DOUBLE) / 5) * 5 AS INT)
                              AS connection_min
  FROM bank_sizes AS b
  JOIN `flight_status` AS i ON CAST(i.`key` AS STRING) = b.inbound_flight_id
  JOIN `flight_status` AS o ON CAST(o.`key` AS STRING) = b.outbound_flight_id
)
WHERE outbound_origin = 'SFO'
  AND outbound_status NOT IN ('DEPARTED', 'LANDED', 'CANCELLED')
  AND inbound_status <> 'CANCELLED'
  AND connection_min < 45;

-- 03_streaming_agent.sql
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
- Holding costs 170 per minute (aircraft, crew, gate, onboard passengers).
- Each misconnected passenger costs 150 handling and goodwill + 15 meal voucher per started 3 hours of wait + the hotel nightly rate if the wait exceeds 6 hours (399 if every partner hotel is sold out) + 120 expected churn.
- Candidate holds are 0 or exactly one bank''s hold_needed_min within the cap. For each, pax_protected = sum of pax in banks with 0 < hold_needed_min <= hold. Choose the hold that maximises net_benefit = pax_protected * misconnect_cost_per_pax - hold_minutes * 170. Prefer the shorter hold on ties. Decide HOLD only if net_benefit > 0.

Reply with ONE JSON object and nothing else (no markdown):
{"decision":"HOLD" or "DEPART_ON_TIME","hold_minutes":int,"pax_at_risk":int,"pax_protected":int,"pax_to_reaccommodate":int,"misconnect_cost_per_pax_usd":number,"hold_cost_usd":number,"misconnect_cost_avoided_usd":number,"net_benefit_usd":number,"alternative_flight_id":string or null,"hotel_name":string or null,"hotel_rooms_to_block":int,"confidence":number between 0 and 1,"rationale":"at most 60 words, cite the numbers","passenger_message_protected":"at most 40 words to passengers whose connection is protected","passenger_message_reaccommodated":"at most 40 words to passengers being rebooked, naming the new flight and hotel"}'
  USING TOOLS hub_context
  COMMENT 'Decides hold-or-go for outbound flights with at-risk connecting passengers at SFO'
  WITH (
    'max_iterations' = '8',
    'handle_exception' = 'continue',
    'request_timeout' = '300'
  );

-- 03_streaming_agent.sql
CREATE VIEW IF NOT EXISTS connection_banks_live AS
SELECT * FROM connection_banks /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */;

-- 03_streaming_agent.sql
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

-- 03_streaming_agent.sql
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
    
    REGEXP_EXTRACT(a.response, '(?s)(\{.*\})', 1)  AS j
  FROM hold_requests AS r,
  LATERAL TABLE(AI_RUN_AGENT('hold_or_go_agent', r.prompt, r.request_id, 'agent_events')) AS a(status, response)
);

-- 04_passenger_outcomes.sql
INSERT INTO passenger_outcomes
SELECT
  CAST(p.`key` AS STRING)                                       AS `key`,
  p.`inbound_flight_id`,
  p.`connecting_flight_id`,
  p.`final_destination`,
  p.`connection_minutes`,
  CASE
    WHEN 30 - p.`connection_minutes` <= 0                                         THEN 'PROTECTED_WITH_ASSIST'
    WHEN d.`decision` = 'HOLD' AND 30 - p.`connection_minutes` <= d.`hold_minutes` THEN 'PROTECTED_BY_HOLD'
    ELSE 'REACCOMMODATE'
  END                                                           AS outcome,
  d.`hold_minutes`,
  d.`alternative_flight_id`,
  d.`hotel_name`,
  CASE
    WHEN 30 - p.`connection_minutes` <= 0
      THEN CONCAT('Your connection to ', p.`connecting_flight_id`, ' is tight. An agent will meet you at the aircraft door and take you to your gate.')
    WHEN d.`decision` = 'HOLD' AND 30 - p.`connection_minutes` <= d.`hold_minutes`
      THEN d.`passenger_message_protected`
    ELSE d.`passenger_message_reaccommodated`
  END                                                           AS message,
  d.`request_id`
FROM `passenger_state` AS p
JOIN hold_decisions AS d
  ON d.`outbound_flight_id` = p.`connecting_flight_id`
WHERE p.`risk` = 'HIGH'
  AND d.`agent_status` = 'SUCCESS';

-- 05_hub_kpis.sql
INSERT INTO hub_kpis
SELECT
  hub                                                                   AS `key`,
  COUNT(*)                                                              AS flights_decided,
  SUM(CASE WHEN `decision` = 'HOLD' THEN 1 ELSE 0 END)                  AS holds,
  SUM(CASE WHEN `decision` = 'DEPART_ON_TIME' THEN 1 ELSE 0 END)        AS departs_on_time,
  SUM(COALESCE(`pax_at_risk`, 0))                                       AS pax_at_risk,
  SUM(COALESCE(`pax_protected`, 0))                                     AS pax_protected,
  SUM(COALESCE(`pax_to_reaccommodate`, 0))                              AS pax_to_reaccommodate,
  SUM(COALESCE(`hotel_rooms_to_block`, 0))                              AS hotel_rooms_to_block,
  SUM(COALESCE(`misconnect_cost_avoided_usd`, 0))                       AS misconnect_cost_avoided_usd,
  SUM(GREATEST(COALESCE(`net_benefit_usd`, 0), 0))                      AS net_benefit_usd,
  SUM(CASE WHEN `agent_status` <> 'SUCCESS' THEN 1 ELSE 0 END)          AS failed_decisions
FROM (SELECT 'SFO' AS hub, * FROM hold_decisions)
GROUP BY hub;
