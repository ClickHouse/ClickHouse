-- A float literal out of the range of an integer key folds the comparison to a constant. A key expression
-- that the analyzer folds to the column gives a relaxed candidate of another type, which must not fold.
DROP TABLE IF EXISTS t_relaxed_float_fold;
CREATE TABLE t_relaxed_float_fold (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY if(isNotNull(4294967295), b, toStringCutToZero(-2147483648)) SETTINGS index_granularity = 100;
INSERT INTO t_relaxed_float_fold SELECT number % 100, number FROM numbers(10000);
SELECT count() FROM t_relaxed_float_fold WHERE b = 100000000000000000000.;
SELECT count() FROM t_relaxed_float_fold PREWHERE b = 100000000000000000000.;
SELECT count() FROM t_relaxed_float_fold WHERE b != 100000000000000000000.;
SELECT count() FROM t_relaxed_float_fold WHERE b = 1234.;
SELECT count() FROM t_relaxed_float_fold WHERE b = 1234.5;
SELECT count() FROM t_relaxed_float_fold WHERE b = -1.;
DROP TABLE t_relaxed_float_fold;
