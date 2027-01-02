-- Tags: distributed

DROP TABLE IF EXISTS t_in_subcolumns_dist;
DROP TABLE IF EXISTS t_in_subcolumns;

CREATE TABLE t_in_subcolumns (k UInt32, n Nullable(UInt32)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_in_subcolumns SELECT number, if(number % 2, number, NULL) FROM numbers(10);
CREATE TABLE t_in_subcolumns_dist AS t_in_subcolumns
    ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t_in_subcolumns);

SET enable_analyzer = 1, enable_parallel_replicas = 0, serialize_query_plan = 0,
    distributed_product_mode = 'local', prefer_global_in_and_join = 0,
    optimize_functions_to_subcolumns = 1, optimize_functions_to_subcolumns_on_shards = 1;

SELECT k % 3 AS g, countIf(k IN (SELECT k FROM t_in_subcolumns WHERE isNotNull(n))) AS c
FROM t_in_subcolumns GROUP BY g ORDER BY g;

-- Both shards read the same local rows. Rewriting `isNotNull` would rename the set in `countIf`.
SELECT k % 3 AS g, countIf(k IN (SELECT k FROM t_in_subcolumns_dist WHERE isNotNull(n))) AS c
FROM t_in_subcolumns_dist GROUP BY g ORDER BY g;

SELECT k IN (SELECT k FROM t_in_subcolumns_dist WHERE isNotNull(n)) AS x, count()
FROM t_in_subcolumns_dist GROUP BY x ORDER BY x;

SELECT k IN (
    SELECT k FROM t_in_subcolumns_dist WHERE isNotNull(n) AND k < 5
    UNION ALL
    SELECT k FROM t_in_subcolumns_dist WHERE isNotNull(n) AND k >= 5
) AS x, count()
FROM t_in_subcolumns_dist GROUP BY x ORDER BY x;

SELECT k % 3 AS g, countIf(k IN (SELECT k FROM t_in_subcolumns_dist WHERE isNotNull(n))) AS c
FROM t_in_subcolumns_dist GROUP BY g ORDER BY g
SETTINGS optimize_functions_to_subcolumns_on_shards = 0;

DROP TABLE t_in_subcolumns_dist;
DROP TABLE t_in_subcolumns;
