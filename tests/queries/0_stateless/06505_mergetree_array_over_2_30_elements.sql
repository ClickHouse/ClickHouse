-- Tags: no-tsan
-- no-tsan: the elements are written one by one, 2^30 of them take about 20 seconds there.

-- https://github.com/ClickHouse/ClickHouse/issues/146855
-- An array with more than 2^30 elements could be inserted, but not read back. Empty tuples take no memory.

SET ast_fuzzer_runs = 0; -- A changed query could print all the elements.

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt32, a Array(Tuple())) ENGINE = MergeTree ORDER BY id;
INSERT INTO t SELECT 1, arrayPushBack(arrayFold((acc, i) -> arrayConcat(acc, acc), range(30), materialize([tuple()])), tuple());
SELECT length(arrayPushBack(a, tuple())) FROM t;
DROP TABLE t;
