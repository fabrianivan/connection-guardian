-- 01_model_tools.sql
CREATE TABLE IF NOT EXISTS agent_events (
  `agent_name`     STRING NOT NULL,
  `job_id`         STRING NOT NULL,
  `request_id`     STRING NOT NULL,
  `statement_name` STRING NOT NULL,
  `iteration`      INT NOT NULL,
  `type`           STRING NOT NULL,
  `data`           STRING NOT NULL,
  `metrics`        STRING
) WITH (
  'value.format' = 'avro-registry'
);

-- 02_connection_banks.sql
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

-- 03_streaming_agent.sql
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

-- 04_passenger_outcomes.sql
CREATE TABLE IF NOT EXISTS passenger_outcomes (
  `key`                 STRING NOT NULL COMMENT 'passenger id',
  `inbound_flight_id`   STRING,
  `outbound_flight_id`  STRING,
  `final_destination`   STRING,
  `connection_minutes`  INT,
  `outcome`             STRING COMMENT 'PROTECTED_WITH_ASSIST | PROTECTED_BY_HOLD | REACCOMMODATE',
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

-- 05_hub_kpis.sql
CREATE TABLE IF NOT EXISTS hub_kpis (
  `key`                        STRING NOT NULL COMMENT 'hub airport',
  `flights_decided`            BIGINT,
  `holds`                      BIGINT,
  `departs_on_time`            BIGINT,
  `pax_at_risk`                BIGINT,
  `pax_protected`              BIGINT,
  `pax_to_reaccommodate`       BIGINT,
  `hotel_rooms_to_block`       BIGINT,
  `misconnect_cost_avoided_usd` DOUBLE,
  `net_benefit_usd`            DOUBLE,
  `failed_decisions`           BIGINT,
  PRIMARY KEY (`key`) NOT ENFORCED
)
DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);
