-- The comparison rewrites must not prune comparisons of arrays by the order of `Field`: a `String` inside an array is
-- padded when compared with a `FixedString`, and a `NULL` inside an array is the greatest element for the comparison
-- functions but the least one for `Field`.

DROP TABLE IF EXISTS t_push_down_not_arrays;
CREATE TABLE t_push_down_not_arrays (s Array(String), a Array(Nullable(Int32))) ENGINE = Memory;
INSERT INTO t_push_down_not_arrays VALUES (['a'], [2]);

SELECT count() FROM t_push_down_not_arrays WHERE NOT (s != [toFixedString('a', 2)] OR s != ['a']);
SELECT count() FROM t_push_down_not_arrays WHERE NOT (s != [toFixedString('a', 2)] OR s != ['a']) SETTINGS optimize_push_down_not = 0;
SELECT count() FROM t_push_down_not_arrays WHERE NOT (NOT (a > [1]) OR NOT (a < [NULL]));
SELECT count() FROM t_push_down_not_arrays WHERE NOT (NOT (a > [1]) OR NOT (a < [NULL])) SETTINGS optimize_push_down_not = 0;

SELECT count() FROM t_push_down_not_arrays WHERE s = [toFixedString('a', 2)] AND s = ['a'];
SELECT count() FROM t_push_down_not_arrays WHERE a > [1] AND a < [NULL];
SELECT count() FROM t_push_down_not_arrays WHERE (s, 1) = (['a'], 1) AND (s, 1) = ([toFixedString('a', 2)], 1);

DROP TABLE t_push_down_not_arrays;
