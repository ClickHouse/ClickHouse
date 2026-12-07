-- Apply schema.sql first in an isolated disposable database.
-- Dynamic timestamps prevent fixture expiry during later test runs.
INSERT INTO agent_step_events
    (tenant_id, run_id, step_id, attempt, revision, run_started_at, kind, status, latency_ms, input_tokens, output_tokens, cost_microusd, eval_score)
SELECT 'a', toUUID('00000000-0000-0000-0000-000000000001'), 1, 1, 1, now64(3), 'model', 'error', 100, 10, 5, 20, NULL;
INSERT INTO agent_step_events
    (tenant_id, run_id, step_id, attempt, revision, run_started_at, kind, status, latency_ms, input_tokens, output_tokens, cost_microusd, eval_score)
SELECT tenant_id, run_id, step_id, attempt, revision, run_started_at, kind, status, latency_ms, input_tokens, output_tokens, cost_microusd, eval_score
FROM agent_step_events;
INSERT INTO agent_step_events
    (tenant_id, run_id, step_id, attempt, revision, run_started_at, kind, status, latency_ms, input_tokens, output_tokens, cost_microusd, eval_score)
SELECT 'a', toUUID('00000000-0000-0000-0000-000000000001'), 1, 1, 2, min(run_started_at), 'model', 'error', 110, 12, 6, 25, NULL
FROM agent_step_events;
INSERT INTO agent_step_events
    (tenant_id, run_id, step_id, attempt, revision, run_started_at, kind, status, latency_ms, input_tokens, output_tokens, cost_microusd, eval_score)
SELECT 'a', toUUID('00000000-0000-0000-0000-000000000001'), 1, 2, 1, min(run_started_at), 'model', 'ok', 150, 20, 10, 40, NULL FROM agent_step_events;
INSERT INTO agent_step_events
    (tenant_id, run_id, step_id, attempt, revision, run_started_at, kind, status, latency_ms, input_tokens, output_tokens, cost_microusd, eval_score)
SELECT 'a', toUUID('00000000-0000-0000-0000-000000000001'), 2, 1, 1, min(run_started_at), 'eval', 'ok', 15, 0, 0, 0, 0.8 FROM agent_step_events;
INSERT INTO agent_step_events
    (tenant_id, run_id, step_id, attempt, revision, run_started_at, kind, status, latency_ms, input_tokens, output_tokens, cost_microusd, eval_score)
SELECT 'b', toUUID('00000000-0000-0000-0000-000000000001'), 1, 1, 1, now64(3), 'tool', 'ok', 20, 0, 0, 5, NULL;
SELECT throwIf(count() != 1, 'tenant a summary missing') FROM agent_run_summary WHERE tenant_id = 'a';
SELECT throwIf(attempts != 3 OR steps != 2 OR failed_attempts != 1 OR input_tokens != 32 OR output_tokens != 16 OR cost_microusd != 65 OR abs(mean_eval_score - 0.8) > 0.00001, 'incorrect deduplicated summary')
FROM agent_run_summary WHERE tenant_id = 'a';
SELECT throwIf(count() != 1, 'tenant b summary missing') FROM agent_run_summary WHERE tenant_id = 'b' AND attempts = 1 AND tool_attempts = 1 AND cost_microusd = 5;
