-- Tags: no-replicated-database, no-parallel-replicas, no-random-merge-tree-settings
-- EXPLAIN output may differ

SET explain_query_plan_default = 'legacy';
-- Pin off: folding partition constants changes the Min-Max parts count in the EXPLAIN (rows unchanged).
SET use_constant_folding_in_index_analysis = 0;

-- { echo }

DROP TABLE IF EXISTS test_int_divide;
CREATE TABLE test_int_divide (x Int32) ENGINE = MergeTree PARTITION BY x ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO test_int_divide VALUES (0), (1), (2), (3), (4);

SELECT * FROM test_int_divide WHERE x != 0 AND intDiv(10, x) > 4 ORDER BY x;

EXPLAIN indexes = 1
SELECT * FROM test_int_divide WHERE x != 0 AND intDiv(10, x) > 4;

DROP TABLE IF EXISTS test_divide;
CREATE TABLE test_divide (x Decimal32(2)) ENGINE = MergeTree PARTITION BY x ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO test_divide VALUES (0), (1), (2);

SELECT * FROM test_divide WHERE x != 0 AND divide(10, x) > 4 ORDER BY x;

EXPLAIN indexes = 1
SELECT * FROM test_divide WHERE x != 0 AND divide(10, x) > 4 ORDER BY x;

-- Test variable / const case: divide(x, 0) is undefined, MinMax must not prune partitions
DROP TABLE IF EXISTS test_div_by_zero_const;
CREATE TABLE test_div_by_zero_const (x Int32) ENGINE = MergeTree PARTITION BY x ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO test_div_by_zero_const VALUES (-2), (-1), (0), (1), (2);

-- divide(x, 0) is undefined so MinMax index must read all 5 parts (no pruning)
EXPLAIN indexes = 1
SELECT * FROM test_div_by_zero_const WHERE divide(x, 0) > 0;
