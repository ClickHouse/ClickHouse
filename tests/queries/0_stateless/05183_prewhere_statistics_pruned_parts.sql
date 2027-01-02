-- Tags: no-random-detach
-- no-random-detach: the oracle is an exact `SharedPartsLocks` delta between the same query with
-- statistics on and off. A random `DETACH`/`ATTACH` before a query takes parts locks of its own,
-- so the delta no longer isolates the statistics loads.

SET min_marks_per_part_to_load_statistics = 0;
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1;
-- Statistics-load counts measure one local planner, without additional parallel-replica candidate plans.
SET enable_parallel_replicas = 0;
SET use_query_cache = 0, use_query_condition_cache = 0;
SET materialize_statistics_on_insert = 1, max_threads = 1;

CREATE TABLE prewhere_statistics_pruned_parts (p UInt32, value UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';

INSERT INTO prewhere_statistics_pruned_parts
SELECT intDiv(number, 10), intDiv(number, 10) * 100 + number % 10 FROM numbers(40);

-- Only statistics can exclude the first three parts: there is no filter on the partition key.
SELECT sum(value) FROM prewhere_statistics_pruned_parts WHERE value >= 300 AND value % 2 = 0
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 1, log_comment = '05183_pruned_off';
SELECT sum(value) FROM prewhere_statistics_pruned_parts WHERE value >= 300 AND value % 2 = 0
SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 1, log_comment = '05183_pruned_on';

SELECT sum(value) FROM prewhere_statistics_pruned_parts WHERE value >= 300 AND value % 2 = 0
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 0, log_comment = '05183_all_off';
SELECT sum(value) FROM prewhere_statistics_pruned_parts WHERE value >= 300 AND value % 2 = 0
SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 0, log_comment = '05183_all_on';

SYSTEM FLUSH LOGS query_log;

-- The statistics estimator increments `LoadedStatistics` once per part whose statistics it collects.
SELECT
    maxIf(stats, log_comment = '05183_pruned_on') = 1,
    maxIf(stats, log_comment = '05183_all_on') = 4
FROM
(
    SELECT log_comment, toInt64(ProfileEvents['LoadedStatistics']) AS stats
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND startsWith(log_comment, '05183_')
);

DROP TABLE prewhere_statistics_pruned_parts;
