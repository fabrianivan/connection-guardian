-- =====================================================================================
-- Connection Guardian · 01 · Model, Real-Time Context Engine tool, agent event log
--
-- Run in a Flink SQL workspace whose catalog = your environment and database = the
-- Kafka cluster that holds the airline topics (flight_status, flight_telemetry,
-- passenger_state, hotel_inventory, ...). scripts/deploy.mjs fills in ${...} values
-- from .env; if you paste this into the Cloud Console, replace them by hand.
-- =====================================================================================

-- 1. LLM for the agent: Confluent managed model inference (no provider API key needed).
--    Available in AWS regions with Managed Model Inference. Run SHOW MODELS to see the
--    model ids in your region. To bring your own key instead, see the commented block.
CREATE MODEL IF NOT EXISTS guardian_llm
  INPUT (prompt STRING)
  OUTPUT (response STRING)
  COMMENT 'LLM behind the Hold-or-Go streaming agent'
  WITH (
    'provider' = 'confluent',
    'task' = 'text_generation',
    'confluent.model' = '${GUARDIAN_MODEL}'
  );

-- Bring-your-own OpenAI key alternative:
-- CREATE CONNECTION openai_conn WITH ('type' = 'openai', 'endpoint' = 'https://api.openai.com/v1/chat/completions', 'api-key' = '<key>');
-- CREATE MODEL guardian_llm INPUT (prompt STRING) OUTPUT (response STRING)
--   WITH ('provider' = 'openai', 'task' = 'text_generation', 'openai.connection' = 'openai_conn', 'openai.model_version' = 'gpt-4o');

-- 2. The Real-Time Context Engine is the MCP interface to Lightning Tables. Giving it to
--    the agent as a tool lets the agent look up live hub state (telemetry, schedule,
--    hotel inventory) with millisecond reads while it reasons.
CREATE CONNECTION IF NOT EXISTS rtce_mcp
  COMMENT 'Real-Time Context Engine (Lightning Tables over MCP) for the SFO hub cluster'
  WITH (
    'type' = 'mcp_server',
    'endpoint' = '${RTCE_MCP_ENDPOINT}',
    'username' = '${CONFLUENT_GLOBAL_API_KEY}',
    'password' = '${CONFLUENT_GLOBAL_API_SECRET}',
    'transport-type' = 'STREAMABLE_HTTP'
  );

CREATE TOOL IF NOT EXISTS hub_context
  USING CONNECTION rtce_mcp
  COMMENT 'Live SFO hub context served from Lightning Tables: flights, telemetry, passengers, hotels'
  WITH (
    'type' = 'mcp',
    'allowed_tools' = 'listTopics,getMetadata,queryData',
    'request_timeout' = '30'
  );

-- 3. Agent event log: every prompt, tool call, tool response and model response of the
--    agent lands here (required schema for AI_RUN_AGENT's system table). The dashboard
--    reads it through a Lightning Table to show the agent's reasoning trace per decision.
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
