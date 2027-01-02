-- The threads that sort a large set of `IN` for index analysis take CPU slots of the concurrency control.
-- Random settings limits: max_bytes_before_external_set=(0, 0); max_bytes_ratio_before_external_set=(0, 0)

SET ignore_format_null_for_explain = 0;

DROP TABLE IF EXISTS t_set_sort_cc;

CREATE TABLE t_set_sort_cc (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_set_sort_cc SELECT number FROM numbers(600000);
-- One part, so that only the sort of the set can take slots for the analysis.
OPTIMIZE TABLE t_set_sort_cc FINAL;

-- `EXPLAIN` builds the set, a scrambled one of 300000 elements, on one thread, and sorts it for the primary key without
-- executing the read, so besides the sort only the pipelines of `EXPLAIN` and of the set take slots, the same in each query.
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, use_query_condition_cache = 0, use_concurrency_control = 1;

SET max_threads_for_indexes = 1, use_concurrency_control_for_indexes = 1, log_comment = '05629_cc_serial';
EXPLAIN indexes = 1 SELECT count() FROM t_set_sort_cc WHERE k IN (SELECT number * 7919 % 300000 FROM numbers(300000) SETTINGS max_threads = 1) FORMAT Null;

SET max_threads_for_indexes = 4, use_concurrency_control_for_indexes = 1, log_comment = '05629_cc_parallel';
EXPLAIN indexes = 1 SELECT count() FROM t_set_sort_cc WHERE k IN (SELECT number * 7919 % 300000 FROM numbers(300000) SETTINGS max_threads = 1) FORMAT Null;

SET max_threads_for_indexes = 4, use_concurrency_control_for_indexes = 0, log_comment = '05629_cc_parallel_without_slots';
EXPLAIN indexes = 1 SELECT count() FROM t_set_sort_cc WHERE k IN (SELECT number * 7919 % 300000 FROM numbers(300000) SETTINGS max_threads = 1) FORMAT Null;

SYSTEM FLUSH LOGS query_log;

WITH (
    SELECT groupArray((log_comment, ProfileEvents['ConcurrencyControlSlotsAcquired'] + ProfileEvents['ConcurrencyControlSlotsAcquiredNonCompeting']))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Explain' AND is_initial_query
) AS slots
SELECT
    -- The parallel sort takes at least the slot of its calling thread, the serial sort takes none.
    arrayFirst(x -> x.1 = '05629_cc_parallel', slots).2 > arrayFirst(x -> x.1 = '05629_cc_serial', slots).2,
    arrayFirst(x -> x.1 = '05629_cc_parallel_without_slots', slots).2 = arrayFirst(x -> x.1 = '05629_cc_serial', slots).2;

DROP TABLE t_set_sort_cc;
