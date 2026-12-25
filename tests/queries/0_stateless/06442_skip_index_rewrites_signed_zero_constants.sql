-- The stored key folds `ifNull(greatest(NULL, -0.0), 0)` to `-0.0`, but with `least_greatest_legacy_null_behavior = 1`
-- the query folds it to `+0.0`. The two values are equal as numbers, but `cityHash64` distinguishes them,
-- so the rewritten form of the key is another expression and must not be used for the analysis.

SET use_query_condition_cache = 0;
SET least_greatest_legacy_null_behavior = 0;

DROP TABLE IF EXISTS t_key_zero;
CREATE TABLE t_key_zero (x UInt64)
ENGINE = MergeTree
ORDER BY cityHash64(x, ifNull(greatest(NULL, toFloat64(-0.0)), toFloat64(0)))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_key_zero SELECT number FROM numbers(100);

SELECT count() FROM t_key_zero
WHERE cityHash64(x, toFloat64(0)) = cityHash64(toUInt64(99), toFloat64(0))
SETTINGS least_greatest_legacy_null_behavior = 1;
SELECT count() FROM t_key_zero
WHERE cityHash64(x, toFloat64(0)) = cityHash64(toUInt64(99), toFloat64(0))
SETTINGS least_greatest_legacy_null_behavior = 1, use_primary_key = 0;

DROP TABLE t_key_zero;

DROP TABLE IF EXISTS t_idx_zero;
CREATE TABLE t_idx_zero
(
    x UInt64,
    INDEX i cityHash64(x, ifNull(greatest(NULL, toFloat64(-0.0)), toFloat64(0))) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_idx_zero SELECT number FROM numbers(100);

SELECT count() FROM t_idx_zero
WHERE cityHash64(x, toFloat64(0)) = cityHash64(toUInt64(99), toFloat64(0))
SETTINGS least_greatest_legacy_null_behavior = 1;
SELECT count() FROM t_idx_zero
WHERE cityHash64(x, toFloat64(0)) = cityHash64(toUInt64(99), toFloat64(0))
SETTINGS least_greatest_legacy_null_behavior = 1, use_skip_indexes = 0;

DROP TABLE t_idx_zero;
