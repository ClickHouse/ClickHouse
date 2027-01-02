-- The constant of a key expression may hold a value of another type inside `Dynamic` when the key is
-- resolved with the settings of the query (here `geoDistance` returns `Float32` instead of `Float64`).
-- Such a key is a different computation, and the filter must not be matched with it.

SET use_query_condition_cache = 0;
SET geo_distance_returns_float64_on_float64_arguments = 1;

DROP TABLE IF EXISTS t_pk_dynamic_const;
DROP TABLE IF EXISTS t_minmax_dynamic_const;

CREATE TABLE t_pk_dynamic_const (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(x, CAST([geoDistance(0., 0., 0., 0.)], 'Array(Dynamic)'))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_pk_dynamic_const SELECT number FROM numbers(100);

SELECT count() FROM t_pk_dynamic_const
WHERE cityHash64(x, CAST([toFloat32(0)], 'Array(Dynamic)')) = cityHash64(toUInt64(99), CAST([toFloat32(0)], 'Array(Dynamic)'))
SETTINGS geo_distance_returns_float64_on_float64_arguments = 0;

SELECT count() FROM t_pk_dynamic_const
WHERE cityHash64(x, CAST([toFloat32(0)], 'Array(Dynamic)')) = cityHash64(toUInt64(99), CAST([toFloat32(0)], 'Array(Dynamic)'))
SETTINGS geo_distance_returns_float64_on_float64_arguments = 0, use_primary_key = 0;

CREATE TABLE t_minmax_dynamic_const
(
    x UInt64,
    INDEX idx cityHash64(x, CAST([geoDistance(0., 0., 0., 0.)], 'Array(Dynamic)')) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_minmax_dynamic_const SELECT number FROM numbers(100);

SELECT count() FROM t_minmax_dynamic_const
WHERE cityHash64(x, CAST([toFloat32(0)], 'Array(Dynamic)')) = cityHash64(toUInt64(99), CAST([toFloat32(0)], 'Array(Dynamic)'))
SETTINGS geo_distance_returns_float64_on_float64_arguments = 0;

SELECT count() FROM t_minmax_dynamic_const
WHERE cityHash64(x, CAST([toFloat32(0)], 'Array(Dynamic)')) = cityHash64(toUInt64(99), CAST([toFloat32(0)], 'Array(Dynamic)'))
SETTINGS geo_distance_returns_float64_on_float64_arguments = 0, use_skip_indexes = 0;

DROP TABLE t_pk_dynamic_const;
DROP TABLE t_minmax_dynamic_const;
