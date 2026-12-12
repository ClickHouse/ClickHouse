-- The column `data_skipping_indices_stats` of `system.part_log` and `system.query_log`.

DROP TABLE IF EXISTS t_skip_index_stats;
DROP TABLE IF EXISTS t_skip_index_stats_replacing;
DROP TABLE IF EXISTS t_skip_index_stats_fact;
DROP TABLE IF EXISTS t_skip_index_stats_dim;
DROP TABLE IF EXISTS t_skip_index_stats_or;
DROP TABLE IF EXISTS t_skip_index_stats_and_or;
DROP TABLE IF EXISTS t_skip_index_stats_packed;
DROP VIEW IF EXISTS v_skip_index_stats_definer;

CREATE TABLE t_skip_index_stats
(
    k UInt64,
    v UInt64,
    s String,
    INDEX v_minmax v TYPE minmax GRANULARITY 1,
    INDEX s_text s TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000;

INSERT INTO t_skip_index_stats SELECT number, number, concat('w', toString(number % 10)) FROM numbers(10000);
INSERT INTO t_skip_index_stats SELECT number + 10000, number + 10000, concat('w', toString(number % 10)) FROM numbers(10000);
OPTIMIZE TABLE t_skip_index_stats FINAL;

-- Without `merge_text_indexes_and_projections_on_delete_only_merges`, a merge that can remove rows
-- calculates the text index again from the merged rows, through temporary segments.
CREATE TABLE t_skip_index_stats_replacing
(
    k UInt64,
    s String,
    INDEX s_text s TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = ReplacingMergeTree ORDER BY k
SETTINGS merge_text_indexes_and_projections_on_delete_only_merges = 0;

INSERT INTO t_skip_index_stats_replacing SELECT number, concat('w', toString(number % 10)) FROM numbers(10000);
INSERT INTO t_skip_index_stats_replacing SELECT number, concat('x', toString(number % 10)) FROM numbers(10000);
OPTIMIZE TABLE t_skip_index_stats_replacing FINAL;

-- A mutation that calculates one index of the packed archive copies the other one into the new archive.
CREATE TABLE t_skip_index_stats_packed (k UInt64, a UInt64, b UInt64, INDEX ia a TYPE minmax GRANULARITY 1, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
    packed_skip_index_max_bytes = 1048576;

INSERT INTO t_skip_index_stats_packed SELECT number, number, number FROM numbers(8192);
ALTER TABLE t_skip_index_stats_packed UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 2;

SYSTEM FLUSH LOGS part_log;

SELECT table, event_type, index, s.mode, s.rows, s.bytes > 0, s.temporary_bytes > 0
FROM system.part_log
ARRAY JOIN
    mapKeys(data_skipping_indices_stats) AS index,
    mapValues(data_skipping_indices_stats) AS s
WHERE database = currentDatabase()
    AND table IN ('t_skip_index_stats', 't_skip_index_stats_replacing')
    AND event_type IN ('NewPart', 'MergeParts')
    AND length(merged_from) != 1
    AND index IN ('v_minmax', 's_text')
ORDER BY table, event_type, index, s.rows;

SELECT index, s.mode, s.rows > 0, s.bytes > 0
FROM system.part_log
ARRAY JOIN
    mapKeys(data_skipping_indices_stats) AS index,
    mapValues(data_skipping_indices_stats) AS s
WHERE database = currentDatabase() AND table = 't_skip_index_stats_packed' AND event_type = 'MutatePart'
ORDER BY index;

-- Both places where a skip index is applied, before the read and at read time.
SELECT sum(k) FROM t_skip_index_stats WHERE v >= 19000
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0, log_comment = '06134_before_read'
FORMAT Null;

SELECT sum(k) FROM t_skip_index_stats WHERE v >= 19000
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, enable_parallel_replicas = 0, log_comment = '06134_at_read'
FORMAT Null;

-- Indexes applied only by a JOIN runtime filter and only by the `ORDER BY ... LIMIT` optimization.
CREATE TABLE t_skip_index_stats_fact (k UInt64, id UInt64, INDEX idx_id id TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 16, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_skip_index_stats_dim (id UInt64, tag String) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_skip_index_stats_fact SELECT number, number FROM numbers(100000);
INSERT INTO t_skip_index_stats_dim SELECT number, if(number < 64, 'hot', 'cold') FROM numbers(1000);

-- A throwing `max_rows_to_read` turns off skip indexes on data read, the test profile sets it.
SELECT count() FROM t_skip_index_stats_fact AS f INNER JOIN t_skip_index_stats_dim AS d ON f.id = d.id WHERE d.tag = 'hot'
SETTINGS enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 1, join_runtime_filter_min_probe_rows = 0,
    query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false', join_algorithm = 'hash',
    use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0, use_query_condition_cache = 0,
    use_statistics_for_part_pruning = 0, enable_parallel_replicas = 0, log_comment = '06134_join_runtime_filter'
FORMAT Null;

SELECT k FROM t_skip_index_stats_fact ORDER BY id LIMIT 1
SETTINGS use_skip_indexes = 1, use_skip_indexes_for_top_k = 1, use_top_k_dynamic_filtering = 0, use_skip_indexes_on_data_read = 0,
    use_query_condition_cache = 0, enable_parallel_replicas = 0, log_comment = '06134_top_k'
FORMAT Null;

-- Indexes that exclude granules only together, under `OR`.
CREATE TABLE t_skip_index_stats_or (k UInt64, a UInt64, b UInt64, INDEX ia a TYPE minmax GRANULARITY 1, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_skip_index_stats_or SELECT number, number, number FROM numbers(128);

SELECT sum(k) FROM t_skip_index_stats_or WHERE a = 5 OR b = 70
SETTINGS use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0,
    use_statistics_for_part_pruning = 0, enable_parallel_replicas = 0, log_comment = '06134_or_before_read'
FORMAT Null;

SELECT sum(k) FROM t_skip_index_stats_or WHERE a = 5 OR b = 70
SETTINGS use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0,
    use_query_condition_cache = 0, use_statistics_for_part_pruning = 0, enable_parallel_replicas = 0, log_comment = '06134_or_at_read'
FORMAT Null;

-- An index outside the `OR` that excludes no granule.
CREATE TABLE t_skip_index_stats_and_or
(
    k UInt64,
    a UInt64,
    b UInt64,
    c UInt64,
    INDEX ia a TYPE minmax GRANULARITY 1,
    INDEX ib b TYPE minmax GRANULARITY 1,
    INDEX ic c TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_skip_index_stats_and_or SELECT number, 1, number, number FROM numbers(128);

SELECT sum(k) FROM t_skip_index_stats_and_or WHERE a >= 1 AND (b = 5 OR c = 70)
SETTINGS use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0,
    use_statistics_for_part_pruning = 0, enable_parallel_replicas = 0, log_comment = '06134_and_or_before_read'
FORMAT Null;

SELECT sum(k) FROM t_skip_index_stats_and_or WHERE a >= 1 AND (b = 5 OR c = 70)
SETTINGS use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0,
    use_query_condition_cache = 0, use_statistics_for_part_pruning = 0, enable_parallel_replicas = 0, log_comment = '06134_and_or_at_read'
FORMAT Null;

-- A text index that answers `count()` itself.
SELECT count() FROM t_skip_index_stats WHERE hasToken(s, 'w3')
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, optimize_trivial_count_query = 1,
    query_plan_optimize_count_from_text_index = 1, max_rows_to_group_by = 0, make_distributed_plan = 0, serialize_query_plan = 0,
    max_rows_to_read = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0, log_comment = '06134_text_count'
FORMAT Null;

-- The body of a `SQL SECURITY DEFINER` view is logged as a child row.
CREATE VIEW v_skip_index_stats_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT sum(k) AS total FROM t_skip_index_stats_or WHERE a = 5;

SELECT * FROM v_skip_index_stats_definer
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0,
    enable_parallel_replicas = 0, log_comment = '06134_definer_view'
FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, replaceOne(index, currentDatabase() || '.', ''), s.parts, s.granules_after < s.granules_before, s.granules_after > 0
FROM system.query_log
ARRAY JOIN
    mapKeys(data_skipping_indices_stats) AS index,
    mapValues(data_skipping_indices_stats) AS s
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND is_initial_query
    AND log_comment IN ('06134_before_read', '06134_at_read', '06134_join_runtime_filter', '06134_top_k', '06134_or_before_read', '06134_or_at_read',
        '06134_and_or_before_read', '06134_and_or_at_read', '06134_text_count')
ORDER BY log_comment, index;

SELECT log_comment, is_initial_query, replaceOne(index, currentDatabase() || '.', ''), s.parts, s.granules_after < s.granules_before, s.granules_after > 0,
    has(used_data_skipping_indices, index)
FROM system.query_log
ARRAY JOIN
    mapKeys(data_skipping_indices_stats) AS index,
    mapValues(data_skipping_indices_stats) AS s
WHERE type = 'QueryFinish'
    AND log_comment = '06134_definer_view'
    AND startsWith(index, currentDatabase() || '.')
ORDER BY is_initial_query, index;

DROP VIEW v_skip_index_stats_definer;
DROP TABLE t_skip_index_stats;
DROP TABLE t_skip_index_stats_replacing;
DROP TABLE t_skip_index_stats_fact;
DROP TABLE t_skip_index_stats_dim;
DROP TABLE t_skip_index_stats_or;
DROP TABLE t_skip_index_stats_and_or;
DROP TABLE t_skip_index_stats_packed;
