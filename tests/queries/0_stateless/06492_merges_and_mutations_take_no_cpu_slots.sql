-- A merge or mutation is suspended between its steps and would keep its CPU slots while it does not run,
-- so merges could wait for each other forever. They must not take CPU slots at all.

DROP TABLE IF EXISTS t_merge_slots;

-- A vertical merge with a projection executes several pipelines.
CREATE TABLE t_merge_slots (k UInt64, v UInt64, s String, PROJECTION p (SELECT v % 10, count() GROUP BY v % 10))
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1;

SYSTEM STOP MERGES t_merge_slots;
INSERT INTO t_merge_slots SELECT number, number, toString(number) FROM numbers(1000);
INSERT INTO t_merge_slots SELECT number, number, toString(number) FROM numbers(1000);

-- A dry run executes the merge on the thread of the query, so it follows the setting of the query.
OPTIMIZE TABLE t_merge_slots DRY RUN PARTS 'all_1_1_0', 'all_2_2_0' SETTINGS use_concurrency_control = 1;
OPTIMIZE TABLE t_merge_slots DRY RUN PARTS 'all_1_1_0', 'all_2_2_0' SETTINGS use_concurrency_control = 0;

SYSTEM START MERGES t_merge_slots;
OPTIMIZE TABLE t_merge_slots FINAL;
ALTER TABLE t_merge_slots UPDATE s = 'x' WHERE v IN (SELECT number FROM numbers(10)) SETTINGS mutations_sync = 1;

SYSTEM FLUSH LOGS part_log, query_log;

SELECT
    'dry run, use_concurrency_control = ' || Settings['use_concurrency_control'] AS operation,
    ProfileEvents['ConcurrencyControlSlotsAcquired'] + ProfileEvents['ConcurrencyControlSlotsAcquiredNonCompeting'] > 0 AS takes_cpu_slots
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Optimize' AND query LIKE '%DRY RUN%'
ORDER BY operation;

SELECT
    event_type,
    merge_algorithm,
    sum(ProfileEvents['ConcurrencyControlSlotsAcquired'] + ProfileEvents['ConcurrencyControlSlotsAcquiredNonCompeting']) > 0 AS takes_cpu_slots
FROM system.part_log
WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 't_merge_slots' AND event_type IN ('MergeParts', 'MutatePart')
GROUP BY event_type, merge_algorithm
ORDER BY event_type;

DROP TABLE t_merge_slots;
