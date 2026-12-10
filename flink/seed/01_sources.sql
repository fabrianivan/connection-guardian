-- =====================================================================================
-- Connection Guardian · seed · 01 · Source tables for a fresh cluster
--
-- Only needed when the cluster does not already carry the airline topics (the shared
-- hackathon cluster does). Same columns as the hackathon topics. Upsert + compacted:
-- each key holds the latest state of one flight, passenger or hotel.
--   flight_status, flight_telemetry, passenger_itineraries, passenger_state
--       <- scripts/feed.mjs (the hub simulator, written through Flink INSERT ... VALUES)
--   hotel_inventory
--       <- Datagen Source connector "partner-hotel-availability" (02_hotel_feed.sql)
-- =====================================================================================

CREATE TABLE IF NOT EXISTS flight_status (
  `key`                 STRING NOT NULL COMMENT 'flight id, e.g. RA601-20261210',
  `origin`              STRING,
  `destination`         STRING,
  `scheduled_departure` TIMESTAMP(6),
  `scheduled_arrival`   TIMESTAMP(6),
  `estimated_departure` TIMESTAMP(6),
  `estimated_arrival`   TIMESTAMP(6),
  `status`              STRING COMMENT 'ON_TIME | DELAYED | BOARDING | DEPARTED | LANDED | CANCELLED',
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE IF NOT EXISTS flight_telemetry (
  `key`                STRING NOT NULL COMMENT 'flight id',
  `as_of`              TIMESTAMP(6),
  `stage`              STRING COMMENT 'CLIMB | CRUISE | DESCENDING | HOLDING | FINAL | LANDED',
  `latitude`           DOUBLE,
  `longitude`          DOUBLE,
  `altitude_ft`        INT,
  `ground_speed_kt`    INT,
  `vertical_speed_fpm` INT,
  `heading_deg`        DOUBLE,
  `distance_to_go_nm`  DOUBLE,
  `hold_ends_at`       TIMESTAMP(6) COMMENT 'set while stage = HOLDING',
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE IF NOT EXISTS passenger_itineraries (
  `key`                  STRING NOT NULL COMMENT 'passenger id',
  `inbound_flight_id`    STRING,
  `inbound_seat`         STRING,
  `connecting_flight_id` STRING,
  `connecting_seat`      STRING,
  `final_destination`    STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE IF NOT EXISTS passenger_state (
  `key`                       STRING NOT NULL COMMENT 'passenger id',
  `inbound_flight_id`         STRING,
  `inbound_seat`              STRING,
  `connecting_flight_id`      STRING,
  `connecting_seat`           STRING,
  `final_destination`         STRING,
  `connection_minutes`        INT,
  `risk`                      STRING COMMENT 'HIGH | OK',
  `inbound_estimated_arrival` TIMESTAMP(6),
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE IF NOT EXISTS hotel_inventory (
  `key`             STRING NOT NULL COMMENT 'hotel name',
  `available_rooms` INT,
  `nightly_rate`    DECIMAL(10, 2),
  `as_of`           TIMESTAMP(6),
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);
