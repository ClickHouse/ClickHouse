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

-- A block with more rows than dictionary entries: all entries are used, then only some of them.
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE r (v LowCardinality(UInt64), s LowCardinality(String), n LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO r SELECT number % 3 AS x, if(x = 2, 'filtered', toString(x)), if(x = 2, NULL, toString(x)) FROM numbers(90);

SELECT v, count(), sum(test_function_deterministic(v, 10)) FROM r GROUP BY v ORDER BY v;
SELECT s, n, count(), sum(test_function_deterministic(s, 10)), sum(test_function_deterministic(n, 10)) FROM r WHERE v != 2 GROUP BY s, n ORDER BY s;

DROP TABLE r;
