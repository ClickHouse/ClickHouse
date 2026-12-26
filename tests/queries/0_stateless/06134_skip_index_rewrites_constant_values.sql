-- Constants with the same spelling and type, but different values, must not let a filter
-- match an alternative (analyzer-rewritten) form of a key or a `minmax` index expression:
-- `[toUInt8(1)]` and `[toUInt64(1)]` as `Array(Dynamic)` are both `[1]`, and every NaN is `nan`.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_dynamic;
CREATE TABLE t_dynamic (x UInt64)
ENGINE = MergeTree
ORDER BY cityHash64(x, CAST([toUInt8(1)], 'Array(Dynamic)'))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_dynamic SELECT number FROM numbers(100);

SELECT count() FROM t_dynamic
WHERE cityHash64(x, CAST([toUInt64(1)], 'Array(Dynamic)')) = cityHash64(toUInt64(99), CAST([toUInt64(1)], 'Array(Dynamic)'));
SELECT count() FROM t_dynamic
WHERE cityHash64(x, CAST([toUInt64(1)], 'Array(Dynamic)')) = cityHash64(toUInt64(99), CAST([toUInt64(1)], 'Array(Dynamic)'))
SETTINGS use_primary_key = 0;
SELECT count() FROM t_dynamic
WHERE cityHash64(x, CAST([toUInt8(1)], 'Array(Dynamic)')) = cityHash64(toUInt64(99), CAST([toUInt8(1)], 'Array(Dynamic)'));

DROP TABLE t_dynamic;

-- A query sent to another server loses the payload of a NaN constant (it is serialized as `nan`),
-- so the result would not depend on the index analysis. Read only on the local server.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_nan;
CREATE TABLE t_nan
(
    x UInt64,
    INDEX idx cityHash64(x, reinterpretAsFloat64(toUInt64(9221120237041090561))) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY cityHash64(x, reinterpretAsFloat64(toUInt64(9221120237041090561))) % 4
ORDER BY cityHash64(x, reinterpretAsFloat64(toUInt64(9221120237041090561)))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_nan SELECT number FROM numbers(100);

SELECT count() FROM t_nan
WHERE cityHash64(x, reinterpretAsFloat64(toUInt64(9221120237041090562))) = cityHash64(toUInt64(99), reinterpretAsFloat64(toUInt64(9221120237041090562)));
SELECT count() FROM t_nan
WHERE cityHash64(x, reinterpretAsFloat64(toUInt64(9221120237041090562))) = cityHash64(toUInt64(99), reinterpretAsFloat64(toUInt64(9221120237041090562)))
SETTINGS use_primary_key = 0, use_skip_indexes = 0, use_partition_pruning = 0;
SELECT count() FROM t_nan
WHERE cityHash64(x, reinterpretAsFloat64(toUInt64(9221120237041090561))) = cityHash64(toUInt64(99), reinterpretAsFloat64(toUInt64(9221120237041090561)));

DROP TABLE t_nan;
