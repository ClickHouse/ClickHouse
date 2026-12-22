-- Profile events of the index analysis of a read and of loading the primary and skip indexes.

DROP TABLE IF EXISTS t_index_counters;

-- One part of 4 granules; the primary index is loaded on first use and not kept in a cache.
CREATE TABLE t_index_counters
(
    k UInt64,
    v UInt64,
    INDEX idx_v v TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0,
    use_primary_key_cache = 0, prewarm_primary_key_cache = 0, primary_key_lazy_load = 1;

INSERT INTO t_index_counters SELECT number, number FROM numbers(32768);
OPTIMIZE TABLE t_index_counters FINAL;

-- A part keeps the primary index it was written with, so reopen the table to make the next query load it.
DETACH TABLE t_index_counters;
ATTACH TABLE t_index_counters;

-- The statistics of `v` would prune the part before its indexes are read. Every skip index granule is timed, so the time is exact.
SET enable_parallel_replicas = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0, use_skip_indexes = 1,
    use_skip_indexes_on_data_read = 0, skip_index_read_time_sample_rate = 1;

SELECT count() FROM t_index_counters WHERE k < 30000 AND v >= 100000 SETTINGS log_comment = '06300_cold';
SELECT count() FROM t_index_counters WHERE k < 30000 AND v >= 100000 SETTINGS log_comment = '06300_warm';
SELECT count() FROM t_index_counters WHERE k < 30000 AND v >= 100000 SETTINGS skip_index_read_time_sample_rate = 0, log_comment = '06300_untimed';

SYSTEM FLUSH LOGS query_log;

SELECT '-- cold: the first query after ATTACH loads the primary index (1 file, timed) and reads the 4 granules of idx_v, which drops them;';
SELECT '-- warm: the primary index is already loaded (0 files, no time), idx_v is read again. Both time the analysis.';
SELECT '-- untimed: skip_index_read_time_sample_rate = 0 counts the granules of idx_v but does not time them.';
SELECT
    log_comment,
    ProfileEvents['IndexAnalysisMicroseconds'] > 0 AS analysis_timed,
    ProfileEvents['LoadedPrimaryIndexFiles'] AS pk_files,
    ProfileEvents['LoadedPrimaryIndexMicroseconds'] > 0 AS pk_timed,
    ProfileEvents['LoadedSecondaryIndexFiles'] AS skip_files,
    ProfileEvents['LoadedSecondaryIndexGranules'] AS skip_granules,
    ProfileEvents['LoadedSecondaryIndexMicroseconds'] > 0 AS skip_timed,
    ProfileEvents['GranulesDroppedBySkipIndexes'] AS dropped_by_skip
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN ('06300_cold', '06300_warm', '06300_untimed')
ORDER BY event_time_microseconds
FORMAT PrettyCompactMonoBlock;

DROP TABLE t_index_counters;
