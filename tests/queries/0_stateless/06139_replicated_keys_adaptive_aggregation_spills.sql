-- The groups of the rows of replicated keys (see `06138_replicated_columns_in_group_by_distinct_limit_by`) are
-- temporaries of a block. They must be released from the memory they were charged to, and not from the memory of the
-- table of the adaptive aggregation: otherwise the table looks empty after a few blocks, and it is no longer written
-- to disk when the memory is over the threshold of the external aggregation.

SET enable_lazy_columns_replication = 1;
SET enable_adaptive_aggregator = 1;
SET max_threads = 1, max_block_size = 65536, max_untracked_memory = 1;
SET max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, min_bytes_before_external_group_by = 1;
SET collect_hash_table_stats_during_aggregation = 0;
-- The profile events of the query are checked below.
SET enable_parallel_replicas = 0;

-- 10000 keys make the table about 1.5 MiB, much more than what its tracker also counts for other objects that the
-- thread allocates and releases while the table is aggregated and written (a few KiB per write).
SELECT count(), sum(c)
FROM
(
    SELECT k, count() AS c
    FROM (SELECT toString(number % 10000) AS k FROM numbers(1048576))
    ARRAY JOIN range(4) AS a
    GROUP BY k
)
SETTINGS log_comment = '06139_spills';

SYSTEM FLUSH LOGS query_log;

-- Every block is over the threshold, so the table is written to disk after every one of the 64 blocks.
-- Without the right accounting it was written only in the first few blocks.
SELECT
    ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped'] > 0 AS skipped,
    ProfileEvents['ExternalAggregationWritePart'] >= 32 AS written_all_along
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06139_spills';
