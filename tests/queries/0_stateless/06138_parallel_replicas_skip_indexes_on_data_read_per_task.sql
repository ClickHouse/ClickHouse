-- Under parallel replicas each read task evaluates fine-grained skip indexes over its own ranges at data read time, so
-- every mark is evaluated once over all replicas, instead of every replica evaluating whole parts.

SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, use_query_cache = 0;
-- With `read_overflow_mode = 'throw'`, a limit on rows to read disables applying skip indexes at data read time.
SET max_rows_to_read = 0;

DROP TABLE IF EXISTS t_skip_per_task;
DROP TABLE IF EXISTS t_skip_per_task_coarse;
DROP TABLE IF EXISTS t_skip_per_task_text;

CREATE TABLE t_skip_per_task
(
    id UInt64,
    msg String,
    INDEX msg_idx msg TYPE tokenbf_v1(512, 3, 0) GRANULARITY 1,
    INDEX mod_idx id % 1000 TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES t_skip_per_task;
-- Three parts of 200 marks; the token is in a few marks of each.
INSERT INTO t_skip_per_task SELECT number, if(number % 1000 = 7, 'error needle', 'info plain') FROM numbers(0, 12800);
INSERT INTO t_skip_per_task SELECT number, if(number % 1000 = 7, 'error needle', 'info plain') FROM numbers(12800, 12800);
INSERT INTO t_skip_per_task SELECT number, if(number % 1000 = 7, 'error needle', 'info plain') FROM numbers(25600, 12800);

-- An index of `GRANULARITY 4`: the tasks of a part evaluate it themselves if the first task of the part has at least 16
-- marks, otherwise they take the result of the part.
CREATE TABLE t_skip_per_task_coarse
(
    id UInt64,
    msg String,
    INDEX msg_idx msg TYPE tokenbf_v1(512, 3, 0) GRANULARITY 4
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_skip_per_task_coarse SELECT * FROM t_skip_per_task;

-- A text index is evaluated per part.
CREATE TABLE t_skip_per_task_text
(
    id UInt64,
    msg String,
    INDEX msg_idx msg TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_skip_per_task_text SELECT * FROM t_skip_per_task;

SET enable_parallel_replicas = 0, optimize_read_in_order = 1;
SELECT count(), sum(id) FROM t_skip_per_task WHERE hasToken(msg, 'needle');
SELECT count(), sum(id) FROM t_skip_per_task_coarse WHERE hasToken(msg, 'needle');
-- The limit is above the number of rows found, so the read in order reads every mark.
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_skip_per_task WHERE hasToken(msg, 'needle') ORDER BY id LIMIT 100);
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_skip_per_task WHERE hasToken(msg, 'needle') ORDER BY id DESC LIMIT 100);
SELECT count(), sum(id) FROM t_skip_per_task WHERE hasToken(msg, 'needle') OR id % 1000 BETWEEN 500 AND 509;
SELECT count(), sum(id) FROM t_skip_per_task_text WHERE hasToken(msg, 'needle');

-- Automatic parallel replicas would run the query in other ways as well, and count their marks too.
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
-- Small segments without the local plan: every replica reads pieces of every part.
SET parallel_replicas_local_plan = 0, parallel_replicas_mark_segment_size = 16;

SELECT count(), sum(id) FROM t_skip_per_task WHERE hasToken(msg, 'needle')
SETTINGS use_indexes_refiner_in_read_pools = 0, log_comment = '06138_tasks';
SELECT count(), sum(id) FROM t_skip_per_task WHERE hasToken(msg, 'needle')
SETTINGS use_indexes_refiner_in_read_pools = 0, parallel_replicas_evaluate_skip_indexes_per_task = 0, log_comment = '06138_parts';
SELECT count(), sum(id) FROM t_skip_per_task_coarse WHERE hasToken(msg, 'needle')
SETTINGS use_indexes_refiner_in_read_pools = 0;
SELECT count(), sum(id) FROM t_skip_per_task_coarse WHERE hasToken(msg, 'needle')
SETTINGS use_indexes_refiner_in_read_pools = 0, parallel_replicas_mark_segment_size = 128, max_threads = 2;
-- A read in order evaluates the indexes per task too.
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_skip_per_task WHERE hasToken(msg, 'needle') ORDER BY id LIMIT 100)
SETTINGS use_indexes_refiner_in_read_pools = 0, log_comment = '06138_in_order';
-- In reverse order the tasks of a part go from its end to its start.
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_skip_per_task WHERE hasToken(msg, 'needle') ORDER BY id DESC LIMIT 100)
SETTINGS use_indexes_refiner_in_read_pools = 0, log_comment = '06138_in_reverse_order';
-- A read in order starts every part with tasks of 1, 2, 4... marks, but its later tasks are large enough for an index of
-- `GRANULARITY 4`, so every task evaluates it over its own ranges. On a remote disk the later tasks are of
-- `merge_tree_min_read_task_size` marks.
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_skip_per_task_coarse WHERE hasToken(msg, 'needle') ORDER BY id LIMIT 100)
SETTINGS use_indexes_refiner_in_read_pools = 0, merge_tree_min_read_task_size = 32, log_comment = '06138_coarse_in_order';
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_skip_per_task_coarse WHERE hasToken(msg, 'needle') ORDER BY id DESC LIMIT 100)
SETTINGS use_indexes_refiner_in_read_pools = 0, merge_tree_min_read_task_size = 32, log_comment = '06138_coarse_in_reverse_order';
-- An `OR` over two indexes keeps a partial result per mark of the task.
SELECT count(), sum(id) FROM t_skip_per_task WHERE hasToken(msg, 'needle') OR id % 1000 BETWEEN 500 AND 509
SETTINGS use_indexes_refiner_in_read_pools = 0, log_comment = '06138_or';
-- A direct read from the text index keeps the read off the replicas with plan-based parallel replicas.
SELECT count(), sum(id) FROM t_skip_per_task_text WHERE hasToken(msg, 'needle')
SETTINGS use_indexes_refiner_in_read_pools = 0, query_plan_direct_read_from_text_index = 0, log_comment = '06138_text';

SET enable_parallel_replicas = 0;
SYSTEM FLUSH LOGS query_log;

-- Per task, every mark is evaluated once, by the task that reads it. Per part, no task evaluates any, and every replica
-- that reads a part evaluates all its marks, so at least the marks of the table are evaluated. The replicas log their own
-- queries. The text index is evaluated per part: its table has the same marks.
WITH (SELECT sum(marks) FROM system.parts WHERE database = currentDatabase() AND table = 't_skip_per_task' AND active) AS marks
SELECT
    i.log_comment,
    multiIf(
        i.log_comment IN ('06138_parts', '06138_text'),
            countIf(NOT q.is_initial_query) > 0 AND sum(q.ProfileEvents['SkipIndexesOnDataReadEvaluatedMarks']) >= marks,
        sum(q.ProfileEvents['SkipIndexesOnDataReadEvaluatedMarks']) = marks),
    sum(q.ProfileEvents['SkipIndexesOnDataReadEvaluatedMarksPerTask']) = if(i.log_comment IN ('06138_parts', '06138_text'), 0, marks)
FROM system.query_log AS q
INNER JOIN
(
    SELECT query_id, log_comment
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
        AND log_comment IN ('06138_tasks', '06138_parts', '06138_in_order', '06138_in_reverse_order', '06138_coarse_in_order',
            '06138_coarse_in_reverse_order', '06138_or', '06138_text')
) AS i ON q.initial_query_id = i.query_id
WHERE q.event_date >= yesterday() AND q.type = 'QueryFinish'
GROUP BY i.log_comment
ORDER BY i.log_comment;

DROP TABLE t_skip_per_task;
DROP TABLE t_skip_per_task_coarse;
DROP TABLE t_skip_per_task_text;
