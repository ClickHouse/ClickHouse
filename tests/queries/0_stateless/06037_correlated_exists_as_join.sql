-- A correlated `EXISTS` with an equality key and another condition on an outer column.
-- Each query runs with `correlated_subqueries_exists_as_join` on and off, and both results must be equal.

SET enable_analyzer = 1;
SET allow_experimental_correlated_subqueries = 1;

DROP TABLE IF EXISTS lineitem_06037;
CREATE TABLE lineitem_06037 (orderkey Int32, suppkey Nullable(Int32), commitdate Date, receiptdate Date) ORDER BY orderkey;
INSERT INTO lineitem_06037 VALUES
    (1, 10, '2020-01-05', '2020-01-06'), (1, 11, '2020-01-05', '2020-01-04'), (1, 10, '2020-01-05', '2020-01-07'),
    (2, 20, '2020-01-05', '2020-01-06'),
    (3, 30, '2020-01-05', '2020-01-06'), (3, 31, '2020-01-05', '2020-01-06'),
    (4, 40, '2020-01-05', '2020-01-06'), (4, NULL, '2020-01-05', '2020-01-04'),
    (5, NULL, '2020-01-05', '2020-01-06'), (5, NULL, '2020-01-05', '2020-01-06');

DROP TABLE IF EXISTS keys_06037;
CREATE TABLE keys_06037 (orderkey Nullable(Int32), suppkey Int32) ORDER BY suppkey;
INSERT INTO keys_06037 VALUES (1, 10), (2, 20), (3, 30), (NULL, 40), (6, 60);

SELECT 'TPC-H Q21 shape';
SELECT orderkey, suppkey FROM lineitem_06037 AS l1
WHERE l1.receiptdate > l1.commitdate
    AND EXISTS (SELECT * FROM lineitem_06037 AS l2 WHERE l2.orderkey = l1.orderkey AND l2.suppkey <> l1.suppkey)
    AND NOT EXISTS (SELECT * FROM lineitem_06037 AS l3
        WHERE l3.orderkey = l1.orderkey AND l3.suppkey <> l1.suppkey AND l3.receiptdate > l3.commitdate)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 1;
SELECT orderkey, suppkey FROM lineitem_06037 AS l1
WHERE l1.receiptdate > l1.commitdate
    AND EXISTS (SELECT * FROM lineitem_06037 AS l2 WHERE l2.orderkey = l1.orderkey AND l2.suppkey <> l1.suppkey)
    AND NOT EXISTS (SELECT * FROM lineitem_06037 AS l3
        WHERE l3.orderkey = l1.orderkey AND l3.suppkey <> l1.suppkey AND l3.receiptdate > l3.commitdate)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 0;

SELECT 'Inequality and a nullable key';
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey = k.orderkey AND l.suppkey > k.suppkey)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 1;
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey = k.orderkey AND l.suppkey > k.suppkey)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 0;

SELECT 'NOT EXISTS with OR in the condition';
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE NOT EXISTS (SELECT * FROM lineitem_06037 AS l
    WHERE l.orderkey = k.orderkey AND (l.suppkey <> k.suppkey OR l.receiptdate < l.commitdate))
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 1;
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE NOT EXISTS (SELECT * FROM lineitem_06037 AS l
    WHERE l.orderkey = k.orderkey AND (l.suppkey <> k.suppkey OR l.receiptdate < l.commitdate))
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 0;

SELECT 'EXISTS under OR';
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE k.suppkey = 60 OR EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey = k.orderkey AND l.suppkey <> k.suppkey)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 1;
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE k.suppkey = 60 OR EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey = k.orderkey AND l.suppkey <> k.suppkey)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 0;

SELECT 'EXISTS in SELECT';
SELECT orderkey, suppkey, EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey = k.orderkey AND l.suppkey <> k.suppkey)
FROM keys_06037 AS k
ORDER BY orderkey, suppkey
SETTINGS correlated_subqueries_exists_as_join = 1;
SELECT orderkey, suppkey, EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey = k.orderkey AND l.suppkey <> k.suppkey)
FROM keys_06037 AS k
ORDER BY orderkey, suppkey
SETTINGS correlated_subqueries_exists_as_join = 0;

SELECT 'Key over an expression';
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey + 1 = k.orderkey + 1 AND l.suppkey <> k.suppkey)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 1;
SELECT orderkey, suppkey FROM keys_06037 AS k
WHERE EXISTS (SELECT * FROM lineitem_06037 AS l WHERE l.orderkey + 1 = k.orderkey + 1 AND l.suppkey <> k.suppkey)
ORDER BY ALL
SETTINGS correlated_subqueries_exists_as_join = 0;

SELECT 'Null-safe equality of floats';
SELECT EXISTS (SELECT 1 FROM values('k UInt8, f Nullable(Float64)', (1, -nan)) AS i WHERE i.k = o.k AND i.f <=> o.f)
FROM values('k UInt8, f Nullable(Float64)', (1, nan)) AS o
SETTINGS correlated_subqueries_exists_as_join = 1, join_algorithm = 'hash', enable_join_runtime_filters = 0;
SELECT EXISTS (SELECT 1 FROM values('k UInt8, f Nullable(Float64)', (1, -nan)) AS i WHERE i.k = o.k AND i.f <=> o.f)
FROM values('k UInt8, f Nullable(Float64)', (1, nan)) AS o
SETTINGS correlated_subqueries_exists_as_join = 0, join_algorithm = 'hash', enable_join_runtime_filters = 0;

SELECT 'Stateful function in a condition';
SELECT EXISTS (SELECT 1 FROM values('k UInt8, v UInt64', (1, 1), (1, 1)) AS i WHERE i.k = o.k AND o.v + rowNumberInAllBlocks() = i.v)
FROM values('k UInt8, v UInt64', (1, 0)) AS o
SETTINGS correlated_subqueries_exists_as_join = 1, max_threads = 1, join_algorithm = 'hash', enable_join_runtime_filters = 0;
SELECT EXISTS (SELECT 1 FROM values('k UInt8, v UInt64', (1, 1), (1, 1)) AS i WHERE i.k = o.k AND o.v + rowNumberInAllBlocks() = i.v)
FROM values('k UInt8, v UInt64', (1, 0)) AS o
SETTINGS correlated_subqueries_exists_as_join = 0, max_threads = 1, join_algorithm = 'hash', enable_join_runtime_filters = 0;

SELECT 'A condition guards a division';
SELECT o.n, EXISTS (SELECT 1 FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS i
    WHERE i.k = o.k AND i.n != o.n AND intDiv(1, i.n - o.n) > 0)
FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS o
ORDER BY o.n
SETTINGS correlated_subqueries_exists_as_join = 1, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_split_filter = 0, query_plan_merge_filter_into_join_condition = 0;
SELECT o.n, EXISTS (SELECT 1 FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS i
    WHERE i.k = o.k AND i.n != o.n AND intDiv(1, i.n - o.n) > 0)
FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS o
ORDER BY o.n
SETTINGS correlated_subqueries_exists_as_join = 0, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_split_filter = 0, query_plan_merge_filter_into_join_condition = 0;

SELECT 'A condition guards a division in a key';
SELECT EXISTS (SELECT 1 FROM values('k UInt8, n UInt64, d UInt64', (1, 1, 0)) AS i
    WHERE i.k = o.k AND i.d != o.x AND i.n = intDiv(toUInt64(1), o.x))
FROM values('k UInt8, x UInt64', (1, 0)) AS o
SETTINGS correlated_subqueries_exists_as_join = 1, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_merge_filter_into_join_condition = 0;
SELECT EXISTS (SELECT 1 FROM values('k UInt8, n UInt64, d UInt64', (1, 1, 0)) AS i
    WHERE i.k = o.k AND i.d != o.x AND i.n = intDiv(toUInt64(1), o.x))
FROM values('k UInt8, x UInt64', (1, 0)) AS o
SETTINGS correlated_subqueries_exists_as_join = 0, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_merge_filter_into_join_condition = 0;

SELECT 'Two branches of AND share a guard';
SELECT o.n, EXISTS (SELECT 1 FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS i
    WHERE (i.k = o.k AND i.n != o.n) AND (intDiv(1, i.n - o.n) > 0 AND i.n != o.n))
FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS o
ORDER BY o.n
SETTINGS correlated_subqueries_exists_as_join = 1, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_split_filter = 0, query_plan_merge_filter_into_join_condition = 0;
SELECT o.n, EXISTS (SELECT 1 FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS i
    WHERE (i.k = o.k AND i.n != o.n) AND (intDiv(1, i.n - o.n) > 0 AND i.n != o.n))
FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS o
ORDER BY o.n
SETTINGS correlated_subqueries_exists_as_join = 1, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_split_filter = 1, query_plan_merge_filter_into_join_condition = 0;
SELECT o.n, EXISTS (SELECT 1 FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS i
    WHERE (i.k = o.k AND i.n != o.n) AND (intDiv(1, i.n - o.n) > 0 AND i.n != o.n))
FROM values('k UInt8, n Int32', (1, 0), (1, 1)) AS o
ORDER BY o.n
SETTINGS correlated_subqueries_exists_as_join = 0, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_split_filter = 0, query_plan_merge_filter_into_join_condition = 0;

SELECT 'A NULL condition guards a division';
SELECT count() FROM values('k Int32, a Int32', (1, 1)) AS o
WHERE EXISTS (SELECT 1 FROM values('k Int32, n Nullable(Int32), d Int32', (1, 5, 1), (1, NULL, 0)) AS i
    WHERE i.k = o.k AND i.n > o.a AND intDiv(100, i.d) >= o.a)
SETTINGS correlated_subqueries_exists_as_join = 1, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash';
SELECT count() FROM values('k Int32, a Int32', (1, 1)) AS o
WHERE EXISTS (SELECT 1 FROM values('k Int32, n Nullable(Int32), d Int32', (1, 5, 1), (1, NULL, 0)) AS i
    WHERE i.k = o.k AND i.n > o.a AND intDiv(100, i.d) >= o.a)
-- Without the rewrite, the division is evaluated for the row with the NULL condition when the filters are not merged.
SETTINGS correlated_subqueries_exists_as_join = 0, short_circuit_function_evaluation = 'force_enable', join_algorithm = 'hash',
    query_plan_merge_filters = 1;

SELECT 'Join algorithm without support of other conditions';
SELECT EXISTS (SELECT 1 FROM values('k UInt8, n UInt8', (1, 1)) AS i WHERE i.k = o.k AND i.n != o.n)
FROM values('k UInt8, n UInt8', (1, 0)) AS o
SETTINGS correlated_subqueries_exists_as_join = 1, join_algorithm = 'auto';
SELECT EXISTS (SELECT 1 FROM values('k UInt8, n UInt8', (1, 1)) AS i WHERE i.k = o.k AND i.n != o.n)
FROM values('k UInt8, n UInt8', (1, 0)) AS o
SETTINGS correlated_subqueries_exists_as_join = 1, join_algorithm = 'partial_merge';
SELECT EXISTS (SELECT 1 FROM values('k UInt8, n UInt8', (1, 1)) AS i WHERE i.k = o.k AND i.n != o.n)
FROM values('k UInt8, n UInt8', (1, 0)) AS o
SETTINGS correlated_subqueries_exists_as_join = 0, join_algorithm = 'auto';

SELECT 'Plan: one join, the outer table is read once';
EXPLAIN
SELECT count() FROM lineitem_06037 AS l1
WHERE EXISTS (SELECT * FROM lineitem_06037 AS l2 WHERE l2.orderkey = l1.orderkey AND l2.suppkey <> l1.suppkey)
SETTINGS correlated_subqueries_exists_as_join = 1, explain_query_plan_default = 'legacy', query_plan_optimize_join_order_randomize = 0,
    query_plan_join_swap_table = 0, correlated_subqueries_default_join_kind = 'left', enable_join_runtime_filters = 0,
    query_plan_convert_any_join_to_semi_or_anti_join = 1, query_plan_remove_unused_columns = 1, enable_parallel_replicas = 0;

-- `sleepEachRow` takes time for each row it gets, and the join would give it other rows than the filter does.
SELECT 'Plan: a function with a side effect keeps the old plan';
EXPLAIN
SELECT count() FROM lineitem_06037 AS l1
WHERE EXISTS (SELECT * FROM lineitem_06037 AS l2 WHERE l2.orderkey = l1.orderkey AND l2.suppkey + sleepEachRow(0) <> l1.suppkey)
SETTINGS correlated_subqueries_exists_as_join = 1, explain_query_plan_default = 'legacy', query_plan_optimize_join_order_randomize = 0,
    query_plan_join_swap_table = 0, correlated_subqueries_default_join_kind = 'left', enable_join_runtime_filters = 0,
    query_plan_convert_any_join_to_semi_or_anti_join = 1, query_plan_remove_unused_columns = 1, enable_parallel_replicas = 0;

DROP TABLE lineitem_06037;
DROP TABLE keys_06037;
