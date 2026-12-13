-- =====================================================================================
-- Connection Guardian · 04 · What each at-risk passenger should hear, right now
--
-- Joins every HIGH-risk connecting passenger with the agent's decision for their
-- outbound flight. Lightning-enabled and keyed by passenger id, so the mobile app,
-- SMS gateway or a customer-service agent can do a point lookup in milliseconds, even
-- when a disruption sends app traffic through the roof.
-- =====================================================================================

CREATE TABLE IF NOT EXISTS passenger_outcomes (
  `key`                 STRING NOT NULL COMMENT 'passenger id',
  `inbound_flight_id`   STRING,
  `outbound_flight_id`  STRING,
  `final_destination`   STRING,
  `connection_minutes`  INT,
  `outcome`             STRING COMMENT 'PROTECTED_WITH_ASSIST | PROTECTED_BY_HOLD | FAST_TRACK | REACCOMMODATE',
  `hold_minutes`        INT,
  `alternative_flight_id` STRING,
  `hotel_name`          STRING,
  `message`             STRING,
  `decision_request_id` STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 3 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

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
    WHEN d.`decision` = 'HOLD' AND d.`hold_minutes` > 0
     AND 30 - p.`connection_minutes` <= d.`hold_minutes` + 8                      THEN 'FAST_TRACK'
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
    WHEN d.`decision` = 'HOLD' AND d.`hold_minutes` > 0 AND 30 - p.`connection_minutes` <= d.`hold_minutes` + 8
      THEN CONCAT(p.`connecting_flight_id`, ' is being held ', CAST(d.`hold_minutes` AS STRING),
                  ' min, but your connection is still very tight. A fast-track agent will meet you at the aircraft door. If you miss it, a seat on ',
                  COALESCE(d.`alternative_flight_id`, 'the next flight'), ' is kept for you.')
    ELSE d.`passenger_message_reaccommodated`
  END                                                           AS message,
  d.`request_id`
FROM `passenger_state` AS p
JOIN hold_decisions AS d
  ON d.`outbound_flight_id` = p.`connecting_flight_id`
WHERE p.`risk` = 'HIGH'
  AND d.`agent_status` = 'SUCCESS';
