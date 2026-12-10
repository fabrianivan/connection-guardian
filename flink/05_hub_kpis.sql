-- =====================================================================================
-- Connection Guardian · 05 · Hub KPIs (one row per hub, Lightning-enabled)
--
-- Lightning Tables answer single-table lookups and filters but not aggregations, so
-- Flink keeps the running totals and Lightning serves them to the dashboard header.
-- =====================================================================================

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
