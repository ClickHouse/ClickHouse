-- Disjuncts that several conjuncts of a filter share are taken out of them when what is left cannot be true together:
-- `(A OR C) AND (B OR C)` is `C OR (A AND B)`, which is `C` if `A AND B` is always false.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, optimize_move_to_prewhere = 1;
SET optimize_redundant_comparisons = 1, optimize_and_compare_chain_max_hash_work = 5000000;

DROP TABLE IF EXISTS t_common_disjuncts;
CREATE TABLE t_common_disjuncts (id UInt32, x Int32, y Int32, w Int32, n Nullable(Int32), s String) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8;
INSERT INTO t_common_disjuncts SELECT number, number % 10, number % 7, number % 10, if(number % 5 = 0, NULL, number % 10), toString(number) FROM numbers(1000);

SELECT '-- the rest of the conjuncts is a contradiction';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (id = 7 OR x = 1) AND (x = 2 OR id = 7) AND y > 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7 OR s = 'a') AND y >= 0 AND (s = 'a' OR x < 3 OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7) AND (x = 4 OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT '-- the contradiction follows from a chain of comparisons';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE ((w > 5 AND x = w) OR id = 7) AND (x < 3 OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT '-- the factored disjunct contradicts another conjunct';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x = 1 OR y = 1) AND (x = 1 OR y != 1) AND x != 1) WHERE explain LIKE 'WHERE%';
SELECT '-- a conjunct that is the shared disjunct implies the others';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE id = 7 AND (x > 3 OR id = 7) AND y = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (id = 7 OR s = 'a') AND (x > 3 OR id = 7 OR s = 'a')) WHERE explain LIKE 'WHERE%';
SELECT '-- PREWHERE';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts PREWHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7)) WHERE explain LIKE 'PREWHERE%';
SELECT '-- the shared disjunct can be NULL: the filter is NULL for the same rows as before';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR n = 7) AND (x < 3 OR n = 7)) WHERE explain LIKE 'WHERE%';

SELECT '-- kept: the rest can be true together, can be NULL, has a non-deterministic function, or the shared disjunct has one';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x > 3 OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (n > 5 OR id = 7) AND (n < 3 OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (rand() % 9 > 5 OR id = 7) AND (rand() % 9 < 3 OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR rand() = 7) AND (x < 3 OR rand() = 7)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7 OR s = 'a') AND (x > 3 OR id = 7 OR s = 'a')) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a String is compared with a FixedString after padding, so `s >= toFixedString(\'9\', 2) AND s <= \'9\'` holds for 9';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (s >= toFixedString('9', 2) OR id = 7) AND (s <= '9' OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_common_disjuncts WHERE (s >= toFixedString('9', 2) OR id = 7) AND (s <= '9' OR id = 7);
SELECT '-- kept: a FixedString is padded to the length of another FixedString, and it is compared with the name of an Enum';
SELECT '-- without the padding: the comparisons below hold for the row';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM values('s FixedString(2), id UInt8', ('a', 0)) WHERE (s >= toFixedString('a', 3) OR id = 7) AND (s <= toFixedString('a', 2) OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM values('s FixedString(2), id UInt8', ('a', 0)) WHERE (s >= toFixedString('a', 3) OR id = 7) AND (s <= toFixedString('a', 2) OR id = 7);
SELECT count() FROM values('s FixedString(2), id UInt8', ('a', 0)) WHERE (s != CAST('a\0' AS Enum8('a\0' = 1)) OR id = 7) AND (s = toFixedString('a', 2) OR id = 7);
SELECT '-- kept: the values of composite types are not compared in the order of the constants, as a NULL in an array is';
SELECT '-- its greatest element, and a String in a tuple is padded too: the comparisons below hold for the row';
DROP TABLE IF EXISTS t_common_disjuncts_composite;
CREATE TABLE t_common_disjuncts_composite (id UInt8, a Array(Nullable(UInt8)), s String) ENGINE = Memory;
INSERT INTO t_common_disjuncts_composite VALUES (0, [1], '9');
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts_composite WHERE (a = [1] OR id = 7) AND (a < [NULL] OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_common_disjuncts_composite WHERE (a = [1] OR id = 7) AND (a < [NULL] OR id = 7);
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts_composite WHERE (tuple(s) >= tuple(toFixedString('9', 2)) OR id = 7) AND (tuple(s) <= tuple('9') OR id = 7)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_common_disjuncts_composite WHERE (tuple(s) >= tuple(toFixedString('9', 2)) OR id = 7) AND (tuple(s) <= tuple('9') OR id = 7);
SELECT '-- the factored disjunct is of a composite type: nothing is decided about the new conjunction';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts_composite WHERE (a = [1] OR id = 7) AND (a = [1] OR id != 7) AND a < [NULL]) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_common_disjuncts_composite WHERE (a = [1] OR id = 7) AND (a = [1] OR id != 7) AND a < [NULL];
DROP TABLE t_common_disjuncts_composite;
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7) SETTINGS optimize_extract_common_expressions = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- the primary key is used for the factored disjunct';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7) SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition: %';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7) SETTINGS enable_parallel_replicas = 0, optimize_extract_common_expressions = 0) WHERE explain LIKE '%Condition: %';

SELECT '-- the results are the same with and without the optimization';
SELECT
    (SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7 OR s = 'a') AND y >= 0 AND (s = 'a' OR x < 3 OR id = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE ((w > 5 AND x = w) OR id = 7) AND (x < 3 OR id = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE (x = 1 OR y = 1) AND (x = 1 OR y != 1) AND x != 1),
    (SELECT count() FROM t_common_disjuncts WHERE id = 7 AND (x > 3 OR id = 7) AND y = 0),
    (SELECT count() FROM t_common_disjuncts WHERE (id = 7 OR s = 'a') AND (x > 3 OR id = 7 OR s = 'a')),
    (SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR n = 7) AND (x < 3 OR n = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE NOT ((x > 5 OR n = 7) AND (x < 3 OR n = 7))),
    (SELECT count() FROM t_common_disjuncts WHERE (n > 5 OR id = 7) AND (n < 3 OR id = 7))
SETTINGS optimize_extract_common_expressions = 1;
SELECT
    (SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7) AND (x < 3 OR id = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR id = 7 OR s = 'a') AND y >= 0 AND (s = 'a' OR x < 3 OR id = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE ((w > 5 AND x = w) OR id = 7) AND (x < 3 OR id = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE (x = 1 OR y = 1) AND (x = 1 OR y != 1) AND x != 1),
    (SELECT count() FROM t_common_disjuncts WHERE id = 7 AND (x > 3 OR id = 7) AND y = 0),
    (SELECT count() FROM t_common_disjuncts WHERE (id = 7 OR s = 'a') AND (x > 3 OR id = 7 OR s = 'a')),
    (SELECT count() FROM t_common_disjuncts WHERE (x > 5 OR n = 7) AND (x < 3 OR n = 7)),
    (SELECT count() FROM t_common_disjuncts WHERE NOT ((x > 5 OR n = 7) AND (x < 3 OR n = 7))),
    (SELECT count() FROM t_common_disjuncts WHERE (n > 5 OR id = 7) AND (n < 3 OR id = 7))
SETTINGS optimize_extract_common_expressions = 0;

DROP TABLE t_common_disjuncts;
