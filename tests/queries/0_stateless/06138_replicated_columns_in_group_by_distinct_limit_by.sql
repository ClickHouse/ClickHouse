-- The rows of a block that refer to the same rows of the nested columns of replicated key columns have equal keys.
-- `GROUP BY`, `DISTINCT`, `LIMIT BY` and the aggregate functions that ignore repeated values find it out
-- without looking at the values. The results must be the same as for full columns.

-- A JOIN replicates the rows of its left table, and the columns of that table stay replicated after it.
SET enable_lazy_columns_replication = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1;
-- The profile events of the query are checked at the end.
SET enable_parallel_replicas = 0;
-- The transform of `DISTINCT` over a sorted stream takes full columns.
SET optimize_distinct_in_order = 0;
SET query_plan_convert_distinct_to_aggregation = 0;

DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;
DROP TABLE IF EXISTS t_single;
DROP VIEW IF EXISTS v_runs;
DROP VIEW IF EXISTS v_single;
DROP VIEW IF EXISTS v_scattered;

CREATE TABLE t_left (k UInt64, s String, n Nullable(String), a Array(String), u String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_right (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_single (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_left SELECT number, 'value_' || toString(number % 50), if(number % 3 = 0, NULL, 'n_' || toString(number % 7)), ['a_' || toString(number % 5), 'b'], 'unique_' || toString(number) FROM numbers(1000);
INSERT INTO t_right SELECT number % 1000, number FROM numbers(20000);
INSERT INTO t_single SELECT number, number FROM numbers(1000);

-- Every row of the left table is repeated 20 times in a row.
CREATE VIEW v_runs AS SELECT l.s AS s, l.n AS n, l.a AS a, r.x AS x FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k;
-- The sorting keeps the columns replicated, and the rows that refer to one row of the left table are apart from each other.
-- (The limit is to keep the sorting where the order of the rows does not matter.)
CREATE VIEW v_scattered AS SELECT s, n, a, x FROM v_runs ORDER BY x LIMIT 1000000;
-- Every row of the left table has one match: the columns are replicated, but no row repeats.
CREATE VIEW v_single AS SELECT l.s AS s, l.n AS n, l.a AS a, l.u AS u, r.x AS x FROM t_left AS l INNER JOIN t_single AS r ON l.k = r.k;

SELECT '-- GROUP BY without aggregate functions';
SELECT count(), sum(cityHash64(s)) FROM (SELECT s FROM v_runs GROUP BY s) SETTINGS log_comment = '06138_group_by_keys';
SELECT count(), sum(cityHash64(s)) FROM (SELECT s FROM v_scattered GROUP BY s);
SELECT s, n FROM v_runs GROUP BY s, n ORDER BY s, n LIMIT 5;
SELECT s, n FROM v_scattered GROUP BY s, n ORDER BY s, n LIMIT 5;
SELECT count() FROM (SELECT n FROM v_runs GROUP BY n);
SELECT a FROM v_scattered GROUP BY a ORDER BY a;
SELECT count() FROM (SELECT s, 'constant' AS c FROM v_runs GROUP BY s, c);
SELECT count() FROM (SELECT s, x % 3 AS m FROM v_runs GROUP BY s, m);
SELECT count() FROM (SELECT s FROM v_runs GROUP BY s WITH TOTALS);
SELECT s FROM v_scattered GROUP BY s ORDER BY s DESC LIMIT 3;

SELECT '-- GROUP BY with aggregate functions';
SELECT s, count(), sum(x), min(x), max(x), uniqExact(x) FROM v_runs GROUP BY s ORDER BY s LIMIT 5;
SELECT s, count(), sum(x), min(x), max(x), uniqExact(x) FROM v_scattered GROUP BY s ORDER BY s LIMIT 5;
SELECT n, count(), sum(x) FROM v_runs GROUP BY n ORDER BY n;
SELECT n, count(), sum(x) FROM v_scattered GROUP BY n ORDER BY n;
SELECT a, count(), avg(x) FROM v_scattered GROUP BY a ORDER BY a;
SELECT s, n, count(), sum(x) FROM v_scattered GROUP BY s, n WITH ROLLUP ORDER BY s, n LIMIT 5;
SELECT s, count() AS c FROM v_scattered GROUP BY s WITH TOTALS ORDER BY c DESC, s LIMIT 3;
SELECT s, x % 2 AS m, count(), sum(x) FROM v_scattered GROUP BY s, m ORDER BY s, m LIMIT 4;
-- The rows of a key keep their order.
SELECT s, groupArray(x) = arraySort(groupArray(x)), any(x), anyLast(x) FROM v_scattered GROUP BY s ORDER BY s LIMIT 3 SETTINGS max_threads = 1;
SELECT s, count(), min(n), max(toString(x)) FROM v_scattered GROUP BY s ORDER BY s LIMIT 3;
SELECT s, count(), min(n), uniqExact(a) FROM v_scattered GROUP BY s ORDER BY s LIMIT 3;
SELECT count(), sum(c) FROM (SELECT s, count() AS c FROM v_scattered GROUP BY s) SETTINGS group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;
SELECT count(), sum(c) FROM (SELECT s, n, count() AS c FROM v_scattered GROUP BY s, n) SETTINGS enable_adaptive_aggregator = 0;
-- Without a `LIMIT` the keys are not ranked, and the key of the rows that refer to one row of the left table is looked up once.
SELECT count(), sum(c), sum(sx), sum(mx), sum(cityHash64(s)) FROM (SELECT s, count() AS c, sum(x) AS sx, max(x) AS mx FROM v_runs GROUP BY s) SETTINGS log_comment = '06138_group_by_aggregates';
SELECT count(), sum(c), sum(sx), sum(cityHash64(s, n)) FROM (SELECT s, n, count() AS c, sum(x) AS sx FROM v_scattered GROUP BY s, n);
SELECT count(), sum(c), sum(cityHash64(s)) FROM (SELECT s, count() AS c FROM v_runs GROUP BY s) SETTINGS log_comment = '06138_group_by_count';
SELECT count(), sum(c), sum(sx) FROM (SELECT s, 'constant' AS k, count() AS c, sum(x) AS sx FROM v_runs GROUP BY s, k);
SELECT count(), sum(c), sum(u) FROM (SELECT a, count() AS c, uniqExact(x) AS u FROM v_scattered GROUP BY a);
SELECT count(), sum(c), sum(sx) FROM (SELECT s, n, count() AS c, sum(x) AS sx FROM v_scattered GROUP BY s, n) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(c), sum(sx) FROM (SELECT s, n, count() AS c, sum(x) AS sx FROM v_scattered GROUP BY s, n) SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;

SELECT '-- DISTINCT';
SELECT count(), sum(cityHash64(s)) FROM (SELECT DISTINCT s FROM v_runs) SETTINGS log_comment = '06138_distinct';
SELECT count(), sum(cityHash64(s)) FROM (SELECT DISTINCT s FROM v_scattered);
SELECT DISTINCT s, n FROM v_scattered ORDER BY s, n LIMIT 5;
SELECT count() FROM (SELECT DISTINCT n FROM v_runs);
SELECT DISTINCT a FROM v_scattered ORDER BY a;
SELECT count() FROM (SELECT DISTINCT s, x % 2 FROM v_runs);
SELECT count() FROM (SELECT DISTINCT s FROM v_runs LIMIT 7);
SELECT count() FROM (SELECT DISTINCT s FROM v_runs) SETTINGS max_bytes_before_external_distinct = 0, max_bytes_ratio_before_external_distinct = 0, log_comment = '06138_distinct_in_memory';
SELECT count(DISTINCT s), count(DISTINCT n), count(DISTINCT s, n) FROM v_scattered;

SELECT '-- LIMIT BY';
SELECT count() FROM (SELECT s, x FROM v_runs LIMIT 3 BY s) SETTINGS log_comment = '06138_limit_by';
SELECT count(), sum(x) FROM (SELECT s, x FROM v_scattered LIMIT 1 BY s);
SELECT count(), sum(x) FROM (SELECT s, x FROM v_scattered LIMIT 2 OFFSET 1 BY s);
SELECT count(), sum(x) FROM (SELECT s, n, x FROM v_scattered LIMIT 3 BY s, n);
SELECT count(), sum(x) FROM (SELECT n, x FROM v_scattered LIMIT 5 BY n);
SELECT count(), sum(x) FROM (SELECT s, x FROM v_scattered LIMIT 0 BY s);
SELECT count(), sum(x) FROM (SELECT s, x FROM v_scattered LIMIT 1000 BY s);
SELECT count() FROM (SELECT s, x FROM v_runs LIMIT 3 BY s) SETTINGS max_bytes_before_external_limit_by = 0, max_bytes_ratio_before_external_limit_by = 0, log_comment = '06138_limit_by_in_memory';
SELECT s, x FROM v_scattered ORDER BY x LIMIT 1 BY s LIMIT 3;

SELECT '-- Aggregate functions without keys';
SELECT uniqExact(s), uniq(s), min(s), max(s), uniqExact(n), min(n), max(n), length(groupUniqArray(s)), uniqExact(a) FROM v_runs SETTINGS log_comment = '06138_functions';
SELECT uniqExact(s), uniq(s), min(s), max(s), uniqExact(n), min(n), max(n), length(groupUniqArray(s)), uniqExact(a) FROM v_scattered;
-- A lone `uniqExact` has a pipeline of its own.
SELECT uniqExact(s) FROM v_runs SETTINGS log_comment = '06138_uniq_exact';
SELECT uniqExact(s) FROM v_scattered;
SELECT uniqExact(n) FROM v_runs;
SELECT uniqExact(length(s)) FROM v_scattered;
-- The result of a function of a replicated column is replicated as well.
SELECT sumDistinct(length(s)), min(length(s)), max(upper(s)), length(groupArrayDistinct(s)) FROM v_runs;
-- The functions that count the rows and the functions of several arguments take every row.
SELECT count(s), count(n), any(s) != '', uniqExact(s, n), uniqExactIf(s, x % 2 = 0), minIf(s, x > 10000), sum(length(s)) FROM v_scattered;
SELECT uniqExactArray(a), minArray(a), length(groupUniqArrayArray(a)) FROM v_runs;
SELECT uniqExactMerge(u) FROM (SELECT uniqExactState(s) AS u FROM v_runs GROUP BY x % 10);
SELECT uniqExactMerge(u) FROM (SELECT uniqExactState(s) AS u FROM v_runs);

SELECT '-- No row repeats';
SELECT count(), sum(cityHash64(s)) FROM (SELECT s FROM v_single GROUP BY s);
SELECT count() FROM (SELECT s, n FROM v_single GROUP BY s, n);
SELECT count(), sum(cityHash64(s)) FROM (SELECT DISTINCT s FROM v_single);
-- Every value of this column is different, so no row repeats whatever way the column was read.
SELECT count() FROM (SELECT DISTINCT u FROM v_single) SETTINGS log_comment = '06138_no_repetition';
SELECT count(), sum(x) FROM (SELECT s, x FROM (SELECT s, x FROM v_single ORDER BY x LIMIT 1000000) LIMIT 2 BY s);
SELECT uniqExact(s), uniq(s), min(s), max(s), uniqExact(n), min(n), max(n), length(groupUniqArray(s)), uniqExact(a) FROM v_single;
SELECT uniqExact(s) FROM v_single;

SYSTEM FLUSH LOGS query_log;

SELECT '-- The repeated rows were skipped (there are none where no row repeats)';
SELECT
    log_comment,
    sum(ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped']) > 0 AS skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment IN (
        '06138_group_by_keys', '06138_group_by_aggregates', '06138_group_by_count', '06138_distinct', '06138_distinct_in_memory', '06138_limit_by', '06138_limit_by_in_memory', '06138_functions', '06138_uniq_exact', '06138_no_repetition')
GROUP BY log_comment
ORDER BY log_comment;

DROP VIEW v_scattered;
DROP VIEW v_single;
DROP VIEW v_runs;
DROP TABLE t_left;
DROP TABLE t_right;
DROP TABLE t_single;
