-- =====================================================================================
-- Connection Guardian · 02 · Connection banks at risk (continuous Flink SQL)
--
-- A "connection bank" is the group of passengers on one inbound flight who connect to
-- one outbound flight at SFO. Their connection time depends only on the two flights,
-- so we compute it at flight level (not per passenger): a 1-minute ETA change touches
-- a handful of bank rows instead of hundreds of passenger rows.
--
-- connection_banks is keyed by '<outbound>|<inbound>', compacted, and Lightning-enabled:
--   * the dashboard and the agent read "all at-risk banks for flight X" with one filter,
--   * the agent statement (03) is triggered by changes to it.
-- =====================================================================================

-- Booked connections per (inbound, outbound) pair. Itineraries are static for the day,
-- so this aggregate only moves when bookings change.
CREATE VIEW IF NOT EXISTS bank_sizes AS
SELECT
  `inbound_flight_id`,
  `connecting_flight_id` AS outbound_flight_id,
  COUNT(*)               AS pax
FROM `passenger_itineraries`
WHERE `connecting_flight_id` IS NOT NULL
GROUP BY `inbound_flight_id`, `connecting_flight_id`;

CREATE TABLE IF NOT EXISTS connection_banks (
  `key`                STRING NOT NULL COMMENT '<outbound flight id>|<inbound flight id>',
  `outbound_flight_id` STRING,
  `destination`        STRING,
  `outbound_std`       TIMESTAMP(6),
  `outbound_etd`       TIMESTAMP(6),
  `outbound_status`    STRING,
  `inbound_flight_id`  STRING,
  `inbound_origin`     STRING,
  `inbound_eta`        TIMESTAMP(6),
  `inbound_status`     STRING,
  `pax`                BIGINT COMMENT 'connecting passengers in this bank',
  `connection_min`     INT COMMENT 'outbound ETD minus inbound ETA, floored to 5 minutes',
  `hold_needed_min`    INT COMMENT '30-minute assisted connection minus connection_min; <= 0 means no hold needed',
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 3 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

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
    -- outbound ETD minus inbound ETA, floored to 5 minutes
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
  AND connection_min < 45;   -- the airline's HIGH-risk threshold
