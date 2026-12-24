-- https://github.com/ClickHouse/ClickHouse/issues/146103
-- A tuple comparison is NULL where a `Nullable` element is NULL, while `IN` gives 0 there, so `NOT` of the chain differs.

SET enable_analyzer = 1;
SET transform_null_in = 0;
SET optimize_min_equality_disjunction_chain_length = 3;

DROP TABLE IF EXISTS t_06474;
CREATE TABLE t_06474
(
    t Tuple(Nullable(UInt8), UInt8),
    n Tuple(Tuple(Nullable(UInt8), UInt8), UInt8),
    l Tuple(LowCardinality(Nullable(String)), UInt8),
    u Tuple(UInt8, UInt8)
)
ENGINE = Memory;
INSERT INTO t_06474 VALUES ((NULL, 1), ((NULL, 1), 1), (NULL, 1), (1, 1)), ((1, 1), ((1, 1), 1), ('a', 1), (5, 1));

SELECT count() FROM t_06474 WHERE NOT (t = (0, 1) OR t = (1, 1) OR t = (2, 1));
SELECT count() FROM t_06474 WHERE NOT (n = ((0, 1), 1) OR n = ((1, 1), 1) OR n = ((2, 1), 1));
SELECT count() FROM t_06474 WHERE NOT (l = ('a', 1) OR l = ('b', 1) OR l = ('c', 1));

SELECT
    t = (0, 1) OR t = (1, 1) OR t = (2, 1),
    n = ((0, 1), 1) OR n = ((1, 1), 1) OR n = ((2, 1), 1),
    l = ('a', 1) OR l = ('b', 1) OR l = ('c', 1)
FROM t_06474 ORDER BY u;

-- A tuple without a `Nullable` element is still rewritten.
SELECT count() FROM t_06474 WHERE NOT (u = (0, 1) OR u = (1, 1) OR u = (2, 1));
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT u = (0, 1) OR u = (1, 1) OR u = (2, 1) FROM t_06474)
WHERE explain ILIKE '%function_name: in%';

DROP TABLE t_06474;
