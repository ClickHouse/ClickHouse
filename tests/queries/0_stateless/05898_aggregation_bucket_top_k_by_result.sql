-- Tags: no-random-settings, no-random-merge-tree-settings
-- The bucket-local Top-K by the result of a rank aggregate that is not a count (`result_bucket_top_k`) keeps only each
-- two-level bucket's best groups by the sort's own comparison. It must return what the plain conversion and sort return.

DROP TABLE IF EXISTS t_bucket_top_k_result;
CREATE TABLE t_bucket_top_k_result (k UInt64, v Int64, f Float64, s String, u String, n Nullable(Int64), d Decimal(18, 4))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1024;

-- `v` and `u` are unique per row, so `max(v)`, `min(v)` and `argMax(u, v)` rank the groups without ties.
-- `f` is a multiple of 0.25, so its sums and averages do not depend on the order of the merge.
INSERT INTO t_bucket_top_k_result
SELECT
    number % 40000 AS k,
    toInt64((number * 2654435761) % 1000003) - 500000 AS v,
    if(number % 99991 = 0, nan, ((number * 37) % 10007) / 4.) AS f,
    toString((number * 7919) % 100003) AS s,
    toString(number) AS u,
    if(number % 7 = 0 OR k < 3, NULL, v) AS n,
    toDecimal64(v, 4) / 3 AS d
FROM numbers(200000);

SET max_threads = 4, max_block_size = 4096, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;

SELECT 'explain';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K by result: 10 descending%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 5) WHERE explain LIKE '%Bucket top-K by result: 5 ascending%';
-- A collation is not part of the selection's comparison, and a count takes the count selection.
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, min(s) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r COLLATE 'en' LIMIT 10) WHERE explain LIKE '%Bucket top-K by result%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, count() AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K by result%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0) WHERE explain LIKE '%Bucket top-K by result%';

-- Every query runs with the optimization and without it; the two halves of the reference are equal.
SELECT 'on';
SET query_plan_aggregation_bucket_top_k = 1;
SELECT 'many groups limit 10', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'many groups limit 100', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 100);
SELECT 'many groups limit 1000', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 1000);
SELECT 'many groups max asc limit 300', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, max(intHash64(number) % 1000003) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r ASC LIMIT 300);
SELECT 'many groups classic limit 1000', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 1000 SETTINGS enable_adaptive_aggregator = 0);
SELECT 'max v desc', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'min v asc', groupArray((k, r)) FROM (SELECT k, min(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'argMax desc', groupArray((k, r)) FROM (SELECT k, argMax(u, v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum desc', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum asc offset', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10 OFFSET 5);
SELECT 'avg desc', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'avg desc nulls first', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10);
SELECT 'max f asc', groupArray(r) FROM (SELECT k, max(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'uniq desc', groupArray(r) FROM (SELECT k % 1000 AS g, uniq(s) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'min s asc', groupArray(r) FROM (SELECT k, min(s) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'sum nullable desc', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum nullable desc nulls first', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10);
SELECT 'sum decimal desc', groupArray(r) FROM (SELECT k, sum(d) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'string key', groupArray(r) FROM (SELECT s, sum(v) AS r FROM t_bucket_top_k_result GROUP BY s ORDER BY r DESC LIMIT 10);
SELECT 'two keys', groupArray((g, r)) FROM (SELECT k % 1000 AS g, s, max(v) AS r FROM t_bucket_top_k_result GROUP BY g, s ORDER BY r DESC LIMIT 10);
SELECT 'nullable key', groupArray((g, r)) FROM (SELECT n % 1000 AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'nullable key null first', groupArray((g, r)) FROM (SELECT n % 1000 AS g, min(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r ASC LIMIT 3);
SELECT 'low cardinality key', groupArray((g, r)) FROM (SELECT toLowCardinality(toString(k % 5000)) AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'other aggregates', groupArray((k, r, c, a)) FROM (SELECT k, max(v) AS r, count() AS c, any(s) = any(s) AS a FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'adaptive off', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10 SETTINGS enable_adaptive_aggregator = 0);
SELECT 'adaptive off sum', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10 SETTINGS enable_adaptive_aggregator = 0);

SELECT 'off';
SET query_plan_aggregation_bucket_top_k = 0;
SELECT 'many groups limit 10', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'many groups limit 100', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 100);
SELECT 'many groups limit 1000', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 1000);
SELECT 'many groups max asc limit 300', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, max(intHash64(number) % 1000003) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r ASC LIMIT 300);
SELECT 'many groups classic limit 1000', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 1000 SETTINGS enable_adaptive_aggregator = 0);
SELECT 'max v desc', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'min v asc', groupArray((k, r)) FROM (SELECT k, min(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'argMax desc', groupArray((k, r)) FROM (SELECT k, argMax(u, v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum desc', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum asc offset', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10 OFFSET 5);
SELECT 'avg desc', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'avg desc nulls first', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10);
SELECT 'max f asc', groupArray(r) FROM (SELECT k, max(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'uniq desc', groupArray(r) FROM (SELECT k % 1000 AS g, uniq(s) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'min s asc', groupArray(r) FROM (SELECT k, min(s) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'sum nullable desc', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum nullable desc nulls first', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10);
SELECT 'sum decimal desc', groupArray(r) FROM (SELECT k, sum(d) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'string key', groupArray(r) FROM (SELECT s, sum(v) AS r FROM t_bucket_top_k_result GROUP BY s ORDER BY r DESC LIMIT 10);
SELECT 'two keys', groupArray((g, r)) FROM (SELECT k % 1000 AS g, s, max(v) AS r FROM t_bucket_top_k_result GROUP BY g, s ORDER BY r DESC LIMIT 10);
SELECT 'nullable key', groupArray((g, r)) FROM (SELECT n % 1000 AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'nullable key null first', groupArray((g, r)) FROM (SELECT n % 1000 AS g, min(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r ASC LIMIT 3);
SELECT 'low cardinality key', groupArray((g, r)) FROM (SELECT toLowCardinality(toString(k % 5000)) AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'other aggregates', groupArray((k, r, c, a)) FROM (SELECT k, max(v) AS r, count() AS c, any(s) = any(s) AS a FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'adaptive off', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10 SETTINGS enable_adaptive_aggregator = 0);
SELECT 'adaptive off sum', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10 SETTINGS enable_adaptive_aggregator = 0);

DROP TABLE t_bucket_top_k_result;
