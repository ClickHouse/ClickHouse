SET query_plan_convert_distinct_to_aggregation = 1;
SET optimize_distinct_in_order = 0, enable_parallel_replicas = 0;
SET max_threads = 1, max_block_size = 8192, max_untracked_memory = 0;
SET max_bytes_before_external_distinct = 0, max_bytes_ratio_before_external_distinct = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0;
SET enable_adaptive_aggregator = 0, distinct_overflow_mode = 'throw';
SET max_rows_in_distinct = 16384, max_bytes_in_distinct = 10485760;

-- Use `UInt64` keys so the aggregator can spill. The inferred `UInt16` uses a fixed-size table.
-- Each part fits under the row limit. The merge must count a key only once across all parts.
SELECT count(), sum(k) FROM (SELECT DISTINCT toUInt64(number % 16384) AS k FROM numbers(65536)
    SETTINGS max_bytes_before_external_distinct = 1)
SETTINGS log_comment = '06302_bytes';
SELECT count() FROM (SELECT DISTINCT toUInt64(number % 16385) AS k FROM numbers(65536))
SETTINGS max_bytes_before_external_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- A hard byte limit still applies to the aggregation state.
SELECT count() FROM (SELECT DISTINCT toUInt64(number % 16384) AS k FROM numbers(65536))
SETTINGS max_bytes_before_external_distinct = 1, max_bytes_in_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- The ratio alone triggers a spill, including for staged records of the adaptive aggregator.
SELECT count(), sum(k) FROM (SELECT DISTINCT toUInt64(number % 16384) AS k FROM numbers(65536)
    SETTINGS max_bytes_ratio_before_external_distinct = 1e-18)
SETTINGS max_memory_usage = 536870912, max_bytes_in_distinct = 0, max_rows_in_distinct = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 0, adaptive_aggregator_freeze_threshold_bytes = 0,
    adaptive_aggregator_disable_thaw = 1, log_comment = '06302_ratio';

-- Both thresholds are off. The outer aggregation has no keys and cannot spill.
SELECT count(), sum(k) FROM (SELECT DISTINCT toUInt64(number % 16384) AS k FROM numbers(65536))
SETTINGS max_bytes_before_external_group_by = 1, log_comment = '06302_disabled';

SYSTEM FLUSH LOGS query_log;

SELECT
    countIf(log_comment = '06302_bytes' AND ProfileEvents['ExternalAggregationWritePart'] > 1 AND ProfileEvents['ExternalAggregationMerge'] > 0),
    countIf(log_comment = '06302_ratio' AND ProfileEvents['AdaptiveAggregationSpills'] > 0),
    countIf(log_comment = '06302_disabled' AND ProfileEvents['ExternalProcessingFilesTotal'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN ('06302_bytes', '06302_ratio', '06302_disabled');
