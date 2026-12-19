-- Tags: no-parallel-replicas
-- no-parallel-replicas: the initiator's EXPLAIN does not show the local projection reads.
SET enable_analyzer = 1;
SET explain_query_plan_default = 'legacy';
SET optimize_use_projections = 1;
SET optimize_use_implicit_projections = 0;
SET optimize_use_projection_filtering = 1;
SET parallel_replicas_local_plan = 1;
SET optimize_aggregation_in_order = 0;
SET min_table_rows_to_use_projection_index = 0;
SET use_query_condition_cache = 0;
SET use_statistics_for_part_pruning = 0;
SET use_skip_indexes_on_data_read = 0;
SET max_threads = 4;

DROP TABLE IF EXISTS t_projection_rewrite;

-- The row filter remains on the one-mark part. Analyzing this part alone would select every mark.
CREATE TABLE t_projection_rewrite (id UInt64, p UInt64, k UInt64, v String)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS allow_part_offset_column_in_projections = 1, index_granularity = 8192,
    index_granularity_bytes = 0, min_index_granularity_bytes = 0, use_const_adaptive_granularity = 1,
    min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_projection_rewrite SELECT number, 0, number % 16, toString(number) FROM numbers(1000);
INSERT INTO t_projection_rewrite SELECT number + 16384, 1, number % 16, toString(number + 16384) FROM numbers(65536);
ALTER TABLE t_projection_rewrite ADD PROJECTION p_off (SELECT _part_offset ORDER BY k);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION p_off SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_rewrite ADD PROJECTION p_full1 (SELECT k, v ORDER BY k);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION p_full1 IN PARTITION 1 SETTINGS mutations_sync = 2;

SELECT countIf(line = 'ReadFromMergeTree (p_full1)'), countIf(line = 'Name: p_off')
FROM
(
    SELECT trimLeft(explain) AS line
    FROM (EXPLAIN indexes = 1 SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 0)
);
SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 0 SETTINGS force_optimize_projection_name = 'p_off';
DROP TABLE t_projection_rewrite;

-- z_off eliminates partition 2 before p_full1 takes partition 1. a_off now filters just partition 0.
CREATE TABLE t_projection_rewrite (id UInt64, p UInt64, k UInt64, q UInt64, v String)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS allow_part_offset_column_in_projections = 1, index_granularity = 8192,
    index_granularity_bytes = 0, min_index_granularity_bytes = 0, use_const_adaptive_granularity = 1,
    min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_projection_rewrite SELECT number, 0, number % 16, 0, toString(number) FROM numbers(16384);
INSERT INTO t_projection_rewrite SELECT number + 16384, 1, number % 16, 0, toString(number + 16384) FROM numbers(65536);
INSERT INTO t_projection_rewrite SELECT number + 81920, 2, number % 16, 1, toString(number + 81920) FROM numbers(16384);
ALTER TABLE t_projection_rewrite ADD PROJECTION a_off (SELECT _part_offset ORDER BY k);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION a_off SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_rewrite ADD PROJECTION z_off (SELECT _part_offset ORDER BY q);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION z_off IN PARTITION 2 SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_rewrite ADD PROJECTION p_full1 (SELECT k, q, v ORDER BY k);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION p_full1 IN PARTITION 1 SETTINGS mutations_sync = 2;

SELECT
    countIf(line = 'Name: z_off'), countIf(line = 'Parts: 2/3'), countIf(line = 'Granules: 10/12'),
    countIf(line = 'Name: a_off'), countIf(line = 'Granules: 2/2'), countIf(line = 'ReadFromMergeTree (p_full1)')
FROM
(
    SELECT trimLeft(explain) AS line
    FROM (EXPLAIN indexes = 1 SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 0 AND q = 0)
);

WITH arrayStringConcat(groupArray(explain)) AS plan
SELECT
    match(plan, '"Name": *"z_off"[^}]*"Initial Parts": *3[^}]*"Selected Parts": *2[^}]*"Initial Granules": *12[^}]*"Selected Granules": *10'),
    match(plan, '"Name": *"a_off"[^}]*"Initial Parts": *1[^}]*"Selected Parts": *1[^}]*"Initial Granules": *2[^}]*"Selected Granules": *2')
FROM (EXPLAIN json = 1, indexes = 1 SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 0 AND q = 0);

SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 0 AND q = 0 SETTINGS force_optimize_projection_name = 'z_off';
DROP TABLE t_projection_rewrite;

-- Both full projection parts match x. Only partition 1 can match k. The read must have one range in either declaration order.
CREATE TABLE t_projection_rewrite (id UInt64, p UInt64, k UInt64, x UInt64, v String)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS allow_part_offset_column_in_projections = 1, index_granularity = 8192,
    index_granularity_bytes = 0, min_index_granularity_bytes = 0, use_const_adaptive_granularity = 1,
    min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_projection_rewrite SELECT number, 0, 2, number, toString(number) FROM numbers(65536);
INSERT INTO t_projection_rewrite SELECT number, 1, 1, number, toString(number) FROM numbers(65536);
ALTER TABLE t_projection_rewrite ADD PROJECTION a_full (SELECT k, x, v ORDER BY x);
ALTER TABLE t_projection_rewrite ADD PROJECTION z_off (SELECT _part_offset ORDER BY k);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION a_full SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION z_off IN PARTITION 0 SETTINGS mutations_sync = 2;

SELECT countIf(line = 'ReadFromMergeTree (a_full)'), countIf(line = 'Ranges: 1'), countIf(line = 'Name: z_off')
FROM
(
    SELECT trimLeft(explain) AS line
    FROM (EXPLAIN indexes = 1 SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 1 AND x = 42)
);
SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 1 AND x = 42 SETTINGS force_optimize_projection_name = 'z_off';

-- `z_off` now removes the only part that has `a_full`. Preferring projections must not make an empty read count.
ALTER TABLE t_projection_rewrite CLEAR PROJECTION a_full IN PARTITION 1 SETTINGS mutations_sync = 2;
SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 1 AND x = 42
SETTINGS prefer_optimize_projection = 1, force_optimize_projection_name = 'a_full'; -- { serverError INCORRECT_DATA }

ALTER TABLE t_projection_rewrite DROP PROJECTION a_full SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_rewrite ADD PROJECTION a_full (SELECT k, x, v ORDER BY x);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION a_full SETTINGS mutations_sync = 2;
SELECT countIf(line = 'ReadFromMergeTree (a_full)'), countIf(line = 'Ranges: 1'), countIf(line = 'Name: z_off')
FROM
(
    SELECT trimLeft(explain) AS line
    FROM (EXPLAIN indexes = 1 SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 1 AND x = 42)
);
SELECT sum(length(v)) FROM t_projection_rewrite WHERE k = 1 AND x = 42 SETTINGS force_optimize_projection_name = 'z_off';
DROP TABLE t_projection_rewrite;

-- The aggregate candidate a_prune prunes partition 0. b_read serves partition 1, leaving partition 2 on the parent.
CREATE TABLE t_projection_rewrite (id UInt64, p UInt64, k UInt64, v String)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS allow_part_offset_column_in_projections = 1, index_granularity = 8192,
    index_granularity_bytes = 0, min_index_granularity_bytes = 0, use_const_adaptive_granularity = 1,
    min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_projection_rewrite SELECT number, 0, 2, toString(number) FROM numbers(16384);
INSERT INTO t_projection_rewrite SELECT number, 1, 1, toString(number) FROM numbers(65536);
INSERT INTO t_projection_rewrite SELECT number, 2, 1, toString(number) FROM numbers(16384);
ALTER TABLE t_projection_rewrite ADD PROJECTION a_prune (SELECT k, sum(id), max(id) GROUP BY k);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION a_prune IN PARTITION 0 SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_rewrite ADD PROJECTION b_read (SELECT k, sum(id) GROUP BY k);
ALTER TABLE t_projection_rewrite MATERIALIZE PROJECTION b_read IN PARTITION 1 SETTINGS mutations_sync = 2;

SELECT countIf(line = 'ReadFromMergeTree (b_read)'), countIf(line = 'Name: a_prune'), countIf(line = 'Parts: 2/3')
FROM
(
    SELECT trimLeft(explain) AS line
    FROM (EXPLAIN indexes = 1 SELECT sum(id) FROM t_projection_rewrite WHERE k = 1)
);
SELECT sum(id) FROM t_projection_rewrite WHERE k = 1 SETTINGS force_optimize_projection_name = 'a_prune';
DROP TABLE t_projection_rewrite;
