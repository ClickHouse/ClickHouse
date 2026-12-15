-- `system.query_log.joins` has an element per executed join with its build, probe and runtime filter statistics.

SET enable_analyzer = 1;
SET log_queries = 1;
SET log_joins = 1;
SET log_processors_profiles = 1;
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_shard_by_pk_ranges = 0;
-- With parallel replicas every replica logs the join for the part of the probe side it read, and the replica
-- that reads the only granule of a small table is the first to ask for it. The test checks the rows of one query.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS joins_log_probe;
DROP TABLE IF EXISTS joins_log_build;

-- 1000 probe rows, 100 build rows, every build key matches one probe row.
CREATE TABLE joins_log_probe (k UInt64, s String) ENGINE = MergeTree ORDER BY k AS SELECT number, toString(number) FROM numbers(1000);
CREATE TABLE joins_log_build (k UInt64, s String) ENGINE = MergeTree ORDER BY k AS SELECT number * 10, toString(number * 10) FROM numbers(100);

SELECT sum(b.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'hash', log_comment = '06016_hash';

SELECT sum(b.k + b2.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k INNER JOIN joins_log_build AS b2 ON p.k = b2.k
SETTINGS join_algorithm = 'hash', query_plan_optimize_join_order_limit = 0, log_comment = '06016_two_joins';

-- A LEFT join emits every probe row, so its matched rows come from the rows that got the default row.
SELECT count(), countIf(b.s != '') FROM joins_log_probe AS p LEFT JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'hash', log_comment = '06016_left';

-- A RIGHT SEMI join outputs each matched build row once, so its matched build rows are counted. Its matched probe rows
-- are not: a build row goes to one probe row only, so the output does not show which probe rows found their key.
SELECT count() FROM joins_log_probe AS p RIGHT SEMI JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'hash', log_comment = '06016_right_semi';

-- A CROSS join matches every row of a side when the other side has a row.
SELECT count() FROM joins_log_build AS b CROSS JOIN (SELECT number FROM numbers(3)) AS t
SETTINGS log_comment = '06016_cross';

SELECT sum(b.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 4, log_comment = '06016_grace_hash';

SELECT sum(b.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'partial_merge', log_comment = '06016_partial_merge';

SELECT sum(b.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'full_sorting_merge', log_comment = '06016_full_sorting_merge';

-- Both tables are sorted by the join key, so the inputs can be split into shards by primary key ranges.
SELECT sum(b.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 1, log_comment = '06016_sharded';

SELECT sum(b.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, log_comment = '06016_runtime_filter';

SELECT count() FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON concat(p.s, 'secret_literal') = concat(b.s, 'secret_literal')
SETTINGS join_algorithm = 'hash', log_comment = '06016_masked_keys';

-- A quote in a column name, which the key names do not quote, must not unmask the literal after it.
SELECT count() FROM (SELECT s AS `it's` FROM joins_log_probe) AS p INNER JOIN joins_log_build AS b
    ON concat(p.`it's`, 'secret_literal') = concat(b.s, 'secret_literal')
SETTINGS join_algorithm = 'hash', log_comment = '06016_masked_keys_quoted_name';

SELECT sum(b.k) FROM joins_log_probe AS p INNER JOIN joins_log_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'hash', log_joins = 0, log_comment = '06016_disabled';

SYSTEM FLUSH LOGS query_log;

-- The joins of the query with the given `log_comment`, one row per join.
CREATE TEMPORARY TABLE joins_log_rows AS
SELECT log_comment AS comment, exception_code,
    plan_step, algorithm, kind, strictness, is_filled, probe_keys, build_keys, key_types, disjuncts, has_residual_condition, hash_table_type,
    build_rows, build_matched_rows, hash_table_entries, hash_table_peak_bytes, grace_buckets, build_time_us, probe_rows, probe_matched_rows, output_rows, probe_time_us,
    runtime_filter_names, runtime_filter_kinds, runtime_filter_build_time_us, runtime_filter_rows_checked, runtime_filter_rows_passed, runtime_filter_rows_skipped, runtime_filter_rows_before_ready, runtime_filter_check_time_us
FROM system.query_log
ARRAY JOIN
    joins.plan_step AS plan_step,
    joins.algorithm AS algorithm,
    joins.kind AS kind,
    joins.strictness AS strictness,
    joins.is_filled AS is_filled,
    joins.probe_keys AS probe_keys,
    joins.build_keys AS build_keys,
    joins.key_types AS key_types,
    joins.disjuncts AS disjuncts,
    joins.has_residual_condition AS has_residual_condition,
    joins.hash_table_type AS hash_table_type,
    joins.build_rows AS build_rows,
    joins.build_matched_rows AS build_matched_rows,
    joins.hash_table_entries AS hash_table_entries,
    joins.hash_table_peak_bytes AS hash_table_peak_bytes,
    joins.grace_buckets AS grace_buckets,
    joins.build_time_us AS build_time_us,
    joins.probe_rows AS probe_rows,
    joins.probe_matched_rows AS probe_matched_rows,
    joins.output_rows AS output_rows,
    joins.probe_time_us AS probe_time_us,
    joins.runtime_filter_names AS runtime_filter_names,
    joins.runtime_filter_kinds AS runtime_filter_kinds,
    joins.runtime_filter_build_time_us AS runtime_filter_build_time_us,
    joins.runtime_filter_rows_checked AS runtime_filter_rows_checked,
    joins.runtime_filter_rows_passed AS runtime_filter_rows_passed,
    joins.runtime_filter_rows_skipped AS runtime_filter_rows_skipped,
    joins.runtime_filter_rows_before_ready AS runtime_filter_rows_before_ready,
    joins.runtime_filter_check_time_us AS runtime_filter_check_time_us
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment LIKE '06016\_%';

SELECT '-- hash';
SELECT
    algorithm, kind, strictness IN ('ALL', 'RIGHT_ANY'), hash_table_type LIKE '%key64',
    length(probe_keys), length(build_keys), key_types, disjuncts, has_residual_condition, is_filled,
    build_rows, hash_table_entries, hash_table_peak_bytes > 0,
    probe_rows, probe_matched_rows, output_rows,
    build_time_us IS NOT NULL, probe_time_us IS NOT NULL,
    round(probe_matched_rows / probe_rows, 2), length(runtime_filter_names), exception_code
FROM joins_log_rows WHERE comment = '06016_hash';

SELECT '-- two joins';
SELECT count(), uniqExact(plan_step), groupArray(output_rows) FROM joins_log_rows WHERE comment = '06016_two_joins';

SELECT '-- left';
SELECT kind, build_rows, probe_rows, probe_matched_rows, output_rows FROM joins_log_rows WHERE comment = '06016_left';

SELECT '-- right semi';
SELECT kind, strictness, build_rows, probe_rows, probe_matched_rows, build_matched_rows, output_rows FROM joins_log_rows WHERE comment = '06016_right_semi';

SELECT '-- cross';
SELECT algorithm, build_rows, probe_rows, probe_matched_rows, build_matched_rows, output_rows FROM joins_log_rows WHERE comment = '06016_cross';

SELECT '-- grace_hash';
SELECT algorithm, grace_buckets >= 1, build_rows, probe_rows, probe_matched_rows, output_rows FROM joins_log_rows WHERE comment = '06016_grace_hash';

SELECT '-- partial_merge';
SELECT algorithm, output_rows FROM joins_log_rows WHERE comment = '06016_partial_merge';

SELECT '-- full_sorting_merge';
SELECT algorithm, output_rows FROM joins_log_rows WHERE comment = '06016_full_sorting_merge';

SELECT '-- sharded';
SELECT algorithm IN ('FULL_SORTING_MERGE', 'PARALLEL_FULL_SORTING_MERGE'), output_rows FROM joins_log_rows WHERE comment = '06016_sharded';

SELECT '-- runtime filter';
-- How many probe rows reach the filter before it is built depends on scheduling, so only bounds are checked.
SELECT
    length(runtime_filter_names), runtime_filter_kinds[1] != '',
    runtime_filter_rows_checked[1] + runtime_filter_rows_skipped[1] + runtime_filter_rows_before_ready[1] BETWEEN 100 AND 1000,
    runtime_filter_rows_passed[1] <= runtime_filter_rows_checked[1],
    runtime_filter_build_time_us[1] IS NOT NULL, length(runtime_filter_check_time_us) = length(runtime_filter_names),
    probe_rows BETWEEN 100 AND 1000, output_rows
FROM joins_log_rows WHERE comment = '06016_runtime_filter';

SELECT '-- masked keys';
SELECT length(probe_keys), arrayExists(x -> position(x, 'secret_literal') > 0, arrayConcat(probe_keys, build_keys)), output_rows
FROM joins_log_rows WHERE comment = '06016_masked_keys';
SELECT length(probe_keys), arrayExists(x -> position(x, 'secret_literal') > 0, arrayConcat(probe_keys, build_keys)), output_rows
FROM joins_log_rows WHERE comment = '06016_masked_keys_quoted_name';

SELECT '-- disabled';
SELECT count() FROM joins_log_rows WHERE comment = '06016_disabled';

DROP TABLE joins_log_probe;
DROP TABLE joins_log_build;
