-- Tags: no-parallel-replicas
-- no-parallel-replicas: the rewrite is skipped with parallel replicas

-- top-k goes below ARRAY JOIN by the leading sort keys that it does not make, with ties

SET explain_query_plan_default = 'legacy', optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0;
SET query_plan_top_k_through_array_join = 1, query_plan_top_k_through_array_join_with_ties = 1;

CREATE TABLE t_aj_prefix (k UInt8, a Array(UInt8), b Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_aj_prefix VALUES (1, [], [1]), (2, [30], [2, 1]), (2, [10, 20], [3]), (3, [5], [4]);

-- the rows with k = 2 tie, so a plain limit below ARRAY JOIN could lose 10
SELECT 'scalar', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT k, x FROM t_aj_prefix ARRAY JOIN a AS x ORDER BY k, x LIMIT 1)
WHERE match(explain, '^ *(Limit \\d|WITH TIES|ARRAY JOIN|Filter column)');
SELECT k, x FROM t_aj_prefix ARRAY JOIN a AS x ORDER BY k, x LIMIT 1;

SELECT 'setting off', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT k, x FROM t_aj_prefix ARRAY JOIN a AS x ORDER BY k, x LIMIT 1 SETTINGS query_plan_top_k_through_array_join_with_ties = 0)
WHERE match(explain, '^ *(Limit \\d|WITH TIES|ARRAY JOIN|Filter column)');

-- x is known below the second ARRAY JOIN
SELECT 'chain', arrayStringConcat(groupArray(trim(explain)), ', ') FROM (EXPLAIN actions = 1
    SELECT x, y FROM t_aj_prefix LEFT ARRAY JOIN a AS x LEFT ARRAY JOIN b AS y ORDER BY x, y LIMIT 2 OFFSET 1)
WHERE match(explain, '^ *(Limit \\d|WITH TIES|LEFT ARRAY JOIN)');
SELECT x, y FROM t_aj_prefix LEFT ARRAY JOIN a AS x LEFT ARRAY JOIN b AS y ORDER BY x, y LIMIT 2 OFFSET 1;

-- the ties cross blocks, same rows as without the rewrite
INSERT INTO t_aj_prefix SELECT number % 5, range(number % 4), range(number % 3) FROM numbers(500);
SELECT sum(cityHash64(*)) FROM (SELECT k, x, y FROM t_aj_prefix ARRAY JOIN a AS x LEFT ARRAY JOIN b AS y ORDER BY k DESC, x, y LIMIT 30 OFFSET 20)
SETTINGS max_block_size = 7;
SELECT sum(cityHash64(*)) FROM (SELECT k, x, y FROM t_aj_prefix ARRAY JOIN a AS x LEFT ARRAY JOIN b AS y ORDER BY k DESC, x, y LIMIT 30 OFFSET 20)
SETTINGS max_block_size = 7, query_plan_top_k_through_array_join = 0;

DROP TABLE t_aj_prefix;
