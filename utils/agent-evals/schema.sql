-- Run in a dedicated database. No model prompts or tool payloads are stored.
CREATE TABLE IF NOT EXISTS agent_step_events
(
    tenant_id String,
    run_id UUID,
    step_id UInt32,
    attempt UInt32,
    revision UInt64,
    run_started_at DateTime64(3, 'UTC'),
    kind Enum8('model' = 1, 'tool' = 2, 'retrieval' = 3, 'eval' = 4),
    status Enum8('ok' = 1, 'error' = 2, 'timeout' = 3),
    latency_ms UInt64,
    input_tokens UInt64 DEFAULT 0,
    output_tokens UInt64 DEFAULT 0,
    cost_microusd UInt64 DEFAULT 0,
    eval_score Nullable(Float64),
    CONSTRAINT score_range CHECK isNull(eval_score) OR (eval_score >= 0 AND eval_score <= 1),
    CONSTRAINT positive_revision CHECK revision > 0 AND attempt > 0
)
ENGINE = ReplacingMergeTree(revision)
ORDER BY (tenant_id, run_id, step_id, attempt)
TTL toDateTime(run_started_at) + INTERVAL 30 DAY DELETE;

-- FINAL collapses delivery retries and corrections before aggregation.
-- Separate attempt IDs remain separate billable attempts.
CREATE VIEW IF NOT EXISTS agent_run_summary AS
SELECT
    tenant_id,
    run_id,
    min(run_started_at) AS started_at,
    count() AS attempts,
    uniqExact(step_id) AS steps,
    countIf(status != 'ok') AS failed_attempts,
    countIf(kind = 'tool') AS tool_attempts,
    sum(input_tokens) AS input_tokens,
    sum(output_tokens) AS output_tokens,
    sum(toUInt128(cost_microusd)) AS cost_microusd,
    quantileExact(0.95)(latency_ms) AS p95_attempt_latency_ms,
    avgIf(eval_score, kind = 'eval' AND status = 'ok') AS mean_eval_score
FROM agent_step_events FINAL
GROUP BY tenant_id, run_id;
