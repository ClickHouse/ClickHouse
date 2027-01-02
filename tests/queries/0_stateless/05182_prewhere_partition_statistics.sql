-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas, no-random-detach
-- no-random-detach: the oracle is an exact `SharedPartsLocks` count, taken as the difference between
-- the same query with statistics on and off. A random `DETACH`/`ATTACH` before a query takes parts
-- locks of its own, so the difference no longer isolates the statistics loads.
-- A scalar predicate on the partition key must restrict PREWHERE statistics to its parts.
SET min_marks_per_part_to_load_statistics = 0;
SET use_statistics_for_part_pruning = 0;
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1;
SET use_query_cache = 0, use_query_condition_cache = 0;
SET materialize_statistics_on_insert = 1, max_threads = 1;

CREATE TABLE prewhere_partition_statistics
(
    team_id UInt32,
    ts Date,
    value UInt64
)
ENGINE = MergeTree
PARTITION BY (team_id, toYYYYMM(ts))
ORDER BY (team_id, ts)
SETTINGS auto_statistics_types = 'basic, uniq_v2',
    min_bytes_for_full_part_storage = '5G';

-- One insert creates exactly one part per partition; no merges need to be stopped.
INSERT INTO prewhere_partition_statistics
SELECT intDiv(number, 2000), if(number % 2000 < 1000, toDate('2026-07-01'), toDate('2026-08-01')), number % 1000
FROM numbers(32000);

SELECT sum(value) FROM prewhere_partition_statistics
WHERE team_id = 3 AND ts = '2026-08-01' AND value % 2 = 0
SETTINGS use_statistics = 0, log_comment = '05182_selected_off';
SELECT sum(value) FROM prewhere_partition_statistics
WHERE team_id = 3 AND ts = '2026-08-01' AND value % 2 = 0
SETTINGS use_statistics = 1, log_comment = '05182_selected_on';

SELECT sum(value) FROM prewhere_partition_statistics WHERE value > 0 AND value < 1000
SETTINGS use_statistics = 0, log_comment = '05182_all_off';
SELECT sum(value) FROM prewhere_partition_statistics WHERE value > 0 AND value < 1000
SETTINGS use_statistics = 1, log_comment = '05182_all_on';

SELECT sum(value) FROM prewhere_partition_statistics
WHERE team_id = 99 AND ts = '2026-08-01' AND value % 2 = 0
SETTINGS use_statistics = 1, log_comment = '05182_absent';

-- Disabling partition pruning must still keep the complete statistics scope.
SELECT sum(value) FROM prewhere_partition_statistics
WHERE team_id = 3 AND ts = '2026-08-01' AND value % 2 = 0
SETTINGS use_statistics = 1, use_partition_pruning = 0, log_comment = '05182_pruning_off';
SELECT sum(value) FROM prewhere_partition_statistics
WHERE team_id = 3 AND ts = '2026-08-01' AND value % 2 = 0
SETTINGS use_statistics = 0, use_partition_pruning = 0, log_comment = '05182_both_off';

SYSTEM FLUSH LOGS query_log;

-- `LoadedStatistics` is incremented once for every part whose statistics are collected, from the
-- statistics cache or from the part. Statistics are collected only for the parts left after
-- partition and primary-key pruning.
SELECT
    maxIf(stats, log_comment = '05182_selected_on') = 1,
    maxIf(stats, log_comment = '05182_all_on') = 32,
    maxIf(stats, log_comment = '05182_pruning_off') = 32,
    countIf(log_comment = '05182_absent' AND ProfileEvents['LoadedStatisticsMicroseconds'] = 0) = 1
FROM
(
    SELECT log_comment, ProfileEvents, toInt64(ProfileEvents['LoadedStatistics']) AS stats
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND startsWith(log_comment, '05182_')
);

DROP TABLE prewhere_partition_statistics;
