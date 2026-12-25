-- A `String` compared with a `FixedString` is padded with zero bytes, so `s = toFixedString('a', 2)` and `s = 'a'`
-- both hold for `'a'`. The comparison rewrites must not fold such a conjunction to false, also when it is made
-- by pushing `NOT` down (issue #116850). Every query must give the same result with the rewrites off.

DROP TABLE IF EXISTS t_not_padding;
CREATE TABLE t_not_padding (s String, lc LowCardinality(String)) ENGINE = Memory;
INSERT INTO t_not_padding VALUES ('a', 'a'), ('b', 'b');

SELECT '-- filter';
SELECT count() FROM t_not_padding WHERE NOT (s != toFixedString('a', 2) OR s != 'a');
SELECT count() FROM t_not_padding WHERE NOT (s != toFixedString('a', 2) OR s != 'a') SETTINGS optimize_push_down_not = 0, optimize_redundant_comparisons = 0;
SELECT count() FROM t_not_padding WHERE s = toFixedString('a', 2) AND s = 'a';
SELECT count() FROM t_not_padding WHERE s = toFixedString('a', 2) AND s != 'a';
SELECT count() FROM t_not_padding WHERE s = toFixedString('a', 2) AND s != 'a' SETTINGS optimize_redundant_comparisons = 0;

SELECT '-- range comparisons';
SELECT count() FROM t_not_padding WHERE NOT (s < toFixedString('a', 2) OR s > 'a');
SELECT count() FROM t_not_padding WHERE NOT (s < toFixedString('a', 2) OR s > 'a') SETTINGS optimize_push_down_not = 0, optimize_redundant_comparisons = 0;
SELECT count() FROM t_not_padding WHERE s >= toFixedString('a', 2) AND s <= 'a';

SELECT '-- LowCardinality';
SELECT count() FROM t_not_padding WHERE NOT (lc != toFixedString('a', 2) OR lc != 'a');
SELECT count() FROM t_not_padding WHERE NOT (lc != toFixedString('a', 2) OR lc != 'a') SETTINGS optimize_push_down_not = 0, optimize_redundant_comparisons = 0;

SELECT '-- projection';
SELECT s, NOT (s != toFixedString('a', 2) OR s != 'a'), s = toFixedString('a', 2) AND s = 'a' FROM t_not_padding ORDER BY s;
SELECT s, NOT (s != toFixedString('a', 2) OR s != 'a'), s = toFixedString('a', 2) AND s = 'a' FROM t_not_padding ORDER BY s SETTINGS optimize_push_down_not = 0, optimize_redundant_comparisons = 0;

SELECT '-- IN made of equals';
SELECT count() FROM t_not_padding WHERE s = toFixedString('a', 2) OR s = toFixedString('c', 2) OR s = toFixedString('d', 2);
SELECT count() FROM t_not_padding WHERE s = toFixedString('a', 2) OR s = toFixedString('c', 2) OR s = toFixedString('d', 2) SETTINGS optimize_min_equality_disjunction_chain_length = 100;

DROP TABLE t_not_padding;
