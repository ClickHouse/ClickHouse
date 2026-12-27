-- Consumers of repeated values across joins, set operations, functions, sorting and aggregation.
SET enable_lazy_columns_replication = 1;
SET query_plan_lift_up_array_join = 0, query_plan_filter_push_down = 0, query_plan_fuse_filter_into_array_join = 0;
SET optimize_move_to_prewhere = 0, query_plan_top_k_through_array_join = 0, query_plan_remove_redundant_sorting = 0;
SET max_threads = 1, enable_parallel_replicas = 0, join_use_nulls = 0, compile_sort_description = 0, async_insert = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS r;

-- `l` holds values of more than 1 KiB, which a sort keeps replicated.
CREATE TABLE t (n UInt64, k String, s String, l String, arr Array(UInt8)) ENGINE = MergeTree ORDER BY n SETTINGS index_granularity = 100;
INSERT INTO t SELECT number, concat('k', toString(number % 50)), concat('s', toString(number)), concat(repeat('l', 1100), toString(number)),
    range(number % 4)
FROM numbers(2000);
CREATE TABLE r (k String, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO r SELECT concat('k', toString(number % 50)), concat('v', toString(number)) FROM numbers(200);

SELECT count() FROM t WHERE s IN (SELECT s FROM t ARRAY JOIN range(3) AS a WHERE n % 2 = 0)
SETTINGS enable_add_distinct_to_in_subqueries = 0;

-- The probe skips the values with a `NULL` key, and their rows match nothing.
SELECT count(), sum(cityHash64(x.s, y.v)) FROM (SELECT k, s FROM (SELECT if(n % 5 = 0, NULL, k) AS k, s FROM t) ARRAY JOIN range(3) AS a) AS x
INNER JOIN r AS y ON x.k = y.k SETTINGS join_algorithm = 'hash';

-- Copies of one `UInt128` key share a lookup, but only one copy satisfies the `ON` condition.
-- Resume the probe across output blocks so the mask also applies to cached matches.
SELECT count(), sum(cityHash64(x.s, y.v)) FROM (SELECT u, a, s FROM (SELECT toUInt128(n % 50) AS u, s FROM t) ARRAY JOIN range(3) AS a) AS x
LEFT JOIN (SELECT toUInt128(number % 50) AS u, toString(number) AS v FROM numbers(200)) AS y ON x.u = y.u AND x.a = 0
SETTINGS join_algorithm = 'hash', max_joined_block_size_rows = 128;

-- The `LIMIT` keeps the runtime filter above the probe's `ARRAY JOIN` without
-- discarding rows. Only keys ending in 1 pass the filter.
SELECT count(), sum(cityHash64(x.s)) FROM (SELECT k, s FROM t ARRAY JOIN range(3) AS a LIMIT 6000) AS x
INNER JOIN (SELECT k FROM r ARRAY JOIN range(2) AS b WHERE endsWith(v, '1')) AS y ON x.k = y.k
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;

SELECT countIf(n % 2 = 0 AND startsWith(upper(s), 'S1')) FROM t ARRAY JOIN range(3) AS a SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT sum(length(arrayStringConcat(arrayMap(e -> concat(toString(e), s), arr)))) FROM t ARRAY JOIN range(3) AS a;

-- Without the join rewrite the set and its probe can each use the shared indexes.
SELECT count(), sum(cityHash64(s, k)) FROM (
    SELECT s, k FROM t ARRAY JOIN range(3) AS a WHERE n % 3 = 0 INTERSECT DISTINCT SELECT s, k FROM t ARRAY JOIN range(2) AS b WHERE n % 2 = 0)
SETTINGS rewrite_intersect_except_distinct_to_join = 0;

-- A direct join must expand all four matches of each key for every copy of the probe row.
SELECT count(), sum(cityHash64(x.s, y.v)) FROM (SELECT k, s FROM t ARRAY JOIN range(3) AS a) AS x INNER ALL JOIN r AS y ON x.k = y.k
SETTINGS join_algorithm = 'direct';

-- Each copy of a row with `k1` must keep one `NULL` even though every other key has four matches.
SELECT count(), count(y.v), min(x.k), max(x.k)
FROM (SELECT k, probe FROM (SELECT k, if(k = 'k1', 'missing', k) AS probe FROM t) ARRAY JOIN range(3) AS a) AS x
LEFT ANTI JOIN r AS y ON x.probe = y.k
SETTINGS join_algorithm = 'direct', join_use_nulls = 1;

-- A block nested-loop join gathers the replicated columns for both the condition and the output.
SELECT count(), sum(cityHash64(x.s, x.l, y.m)) FROM (SELECT n, s, l FROM t ARRAY JOIN range(2) AS a WHERE n < 50) AS x
LEFT JOIN (SELECT number AS m FROM numbers(20)) AS y ON x.n < y.m AND x.s != toString(y.m)
SETTINGS allow_block_nested_loop_join = 1;

-- Both sides are replicated. Of the four buckets, three go through bucket files.
SELECT count(), sum(cityHash64(x.s, y.v))
FROM (SELECT k, s FROM t ARRAY JOIN range(2) AS a) AS x
INNER JOIN (SELECT k, v FROM r ARRAY JOIN range(2) AS b) AS y ON x.k = y.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 4;

-- Two uses force materialization. The filter leaves half of the values unreferenced.
WITH m AS MATERIALIZED (SELECT s FROM t ARRAY JOIN range(3) AS r WHERE n % 2 = 0)
SELECT count(), sum(cityHash64(s)) FROM (SELECT s FROM m UNION ALL SELECT s FROM m)
SETTINGS enable_materialized_cte = 1;

-- Each input chunk has two copies of each value. Sorting by `r` first keeps just one copy of
-- each value at the limit, so a later re-merge combines full and replicated chunks.
SELECT sum(cityHash64(rowNumberInAllBlocks(), l)) FROM (SELECT l FROM t ARRAY JOIN range(2) AS r ORDER BY r, cityHash64(n) LIMIT 150)
SETTINGS max_block_size = 100, max_bytes_before_remerge_sort = 200000, remerge_sort_lowered_memory_bytes_ratio = 0,
    use_top_k_dynamic_filtering = 0, max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;

-- Both extremes must be `s1` even though the values column also contains `s0` and `s999`.
SELECT s FROM t ARRAY JOIN range(3) AS a WHERE n = 1 SETTINGS extremes = 1;

-- The aggregates must follow the permutation of the indexes, even when the stored values stay in their original order.
SELECT cityHash64(any(l)), cityHash64(argMin(l, l)), cityHash64(argMax(l, l))
FROM (SELECT l FROM t ARRAY JOIN range(3) AS a ORDER BY cityHash64(n, a));

DROP TABLE t;
DROP TABLE r;
