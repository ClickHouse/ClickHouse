-- The groups of the rows of replicated keys (see `06138_replicated_columns_in_group_by_distinct_limit_by`) are
-- temporaries of a block. They must be released from the memory they were charged to, and not from the memory of the
-- table of the adaptive aggregation: otherwise the table looks empty after a few blocks, and it is no longer written
-- to disk when the memory is over the threshold of the external aggregation.

SET enable_lazy_columns_replication = 1;
SET enable_adaptive_aggregator = 1;
-- The default, so the table does not freeze: a frozen one is written to disk only when its states grow.
SET adaptive_aggregator_freeze_threshold_bytes = 4194304;
SET max_threads = 1, max_block_size = 65536, max_untracked_memory = 1;
SET max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, min_bytes_before_external_group_by = 1;
SET collect_hash_table_stats_during_aggregation = 0;
-- The profile events of the query are checked below.
SET enable_parallel_replicas = 0;

-- The keys are long, because a table is written to disk only when it takes more memory than an empty one.
SELECT count(), sum(c)
FROM
(
    SELECT k, count() AS c
    FROM (SELECT repeat(toString(number % 100), 50) AS k FROM numbers(1048576))
    ARRAY JOIN range(4) AS a
    GROUP BY k
)
SETTINGS log_comment = '06139_spills';

SYSTEM FLUSH LOGS query_log;

-- Every block is over the threshold, so the table is written to disk after every one of the 64 blocks.
-- Without the right accounting it would be written only at the start.
SELECT
    ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped'] > 0 AS skipped,
    ProfileEvents['AdaptiveAggregationTableSpills'] >= 32 AS written_all_along
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06139_spills';
