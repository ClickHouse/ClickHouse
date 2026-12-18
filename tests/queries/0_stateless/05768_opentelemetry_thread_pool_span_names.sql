-- The span of a thread pool job is named after the job: the name is passed to the pool at scheduling
-- (by the callback runner, or with `attachedJob` through `ThreadFromGlobalPool` and the pools).
SET opentelemetry_start_trace_probability = 1;
-- The temporary table below is filled from system tables, which parallel replicas would read on another replica.
SET enable_parallel_replicas = 0;

-- The initiator merges the aggregated blocks of the shards on the aggregator's pool; the result is
-- pulled by the executor thread of the TCP handler.
-- CI may inject adaptive aggregator freeze thresholds that, without memory-bound merging, merge without the pool.
SET log_comment = 'otel pool spans: query';
SELECT number % 200000 AS k, count() FROM remote('127.0.0.{1,2}', numbers_mt(500000)) GROUP BY k FORMAT Null
    SETTINGS max_threads = 4, group_by_two_level_threshold = 1000, distributed_aggregation_memory_efficient = 0,
        adaptive_aggregator_freeze_threshold = 16384, adaptive_aggregator_freeze_threshold_bytes = 4194304, adaptive_aggregator_disable_thaw = 0;

SET opentelemetry_start_trace_probability = 0, log_comment = '';
SYSTEM FLUSH LOGS query_log, opentelemetry_span_log;

CREATE TEMPORARY TABLE traces ENGINE = Memory AS
SELECT trace_id
FROM system.opentelemetry_span_log
WHERE finish_date >= yesterday() AND operation_name = 'query'
    AND attribute['clickhouse.query_id'] IN (SELECT query_id FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = 'otel pool spans: query');

-- A pool span is logged when the worker finishes the job, which can be after the client has the result.
SELECT throwIf(countIf(operation_name = 'AggregatorPool') > 0 AND countIf(operation_name = 'QueryPullPipeEx') > 0)
FROM system.opentelemetry_span_log
WHERE finish_date >= yesterday() AND trace_id IN (SELECT trace_id FROM traces)
FORMAT Null; -- { retry 30 until serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT DISTINCT operation_name
FROM system.opentelemetry_span_log
WHERE finish_date >= yesterday() AND trace_id IN (SELECT trace_id FROM traces)
    AND operation_name IN ('AggregatorPool', 'QueryPullPipeEx')
ORDER BY ALL;
