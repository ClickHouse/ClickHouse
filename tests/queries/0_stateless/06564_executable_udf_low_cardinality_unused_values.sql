-- A deterministic executable UDF with one `LowCardinality` argument gets only the values that the rows use: not the
-- default value of the dictionary and not the values of filtered, deleted and hidden rows. None of these is a number here.
-- `test_function_deterministic` is configured in `tests/config/test_function.xml`, it adds its two arguments of type `UInt64`.

CREATE TABLE t (id UInt32, s LowCardinality(String), n LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, '1', '3'), (2, '2', '4'), (3, 'filtered', NULL), (4, 'hidden', 'hidden'), (5, 'deleted', 'deleted');

SELECT id, test_function_deterministic(s, 10), test_function_deterministic(n, 10) FROM t WHERE id < 3 ORDER BY id;

DELETE FROM t WHERE id IN (3, 5);
CREATE ROW POLICY p ON t USING id != 4 TO ALL;
SELECT id, test_function_deterministic(s, 10), test_function_deterministic(n, 10) FROM t ORDER BY id;

DROP ROW POLICY p ON t;
DROP TABLE t;
