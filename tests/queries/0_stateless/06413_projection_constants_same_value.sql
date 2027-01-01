-- An aggregate projection is used only when its constants are the same values as the constants of the query:
-- `Field` equality is true for `0.` and `-0.`, and for the values of other types in `Dynamic`.
-- https://github.com/ClickHouse/ClickHouse/issues/139545

SET enable_analyzer = 1;
SET optimize_use_projections = 1;

DROP TABLE IF EXISTS t_dynamic;
DROP TABLE IF EXISTS t_float;

CREATE TABLE t_dynamic
(
    x UInt64,
    PROJECTION p (SELECT cityHash64(x, CAST([toUInt8(1)], 'Array(Dynamic)')) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_dynamic SELECT number FROM numbers(1000);

SELECT 'Dynamic, same type', (SELECT sum(h) FROM (SELECT cityHash64(x, CAST([toUInt8(1)], 'Array(Dynamic)')) AS h, count() FROM t_dynamic GROUP BY h) SETTINGS force_optimize_projection = 1)
    = (SELECT sum(h) FROM (SELECT cityHash64(x, CAST([toUInt8(1)], 'Array(Dynamic)')) AS h, count() FROM t_dynamic GROUP BY h) SETTINGS optimize_use_projections = 0);
SELECT 'Dynamic, other type', (SELECT sum(h) FROM (SELECT cityHash64(x, CAST([toUInt64(1)], 'Array(Dynamic)')) AS h, count() FROM t_dynamic GROUP BY h) SETTINGS optimize_use_projections = 1)
    = (SELECT sum(h) FROM (SELECT cityHash64(x, CAST([toUInt64(1)], 'Array(Dynamic)')) AS h, count() FROM t_dynamic GROUP BY h) SETTINGS optimize_use_projections = 0);
SELECT 'Dynamic, other type, no projection';
SELECT count() FROM (SELECT cityHash64(x, CAST([toUInt64(1)], 'Array(Dynamic)')) AS h, count() FROM t_dynamic GROUP BY h) SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

CREATE TABLE t_float
(
    x UInt64,
    PROJECTION p (SELECT cityHash64(x, toFloat64(0)) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_float SELECT number FROM numbers(1000);

SELECT 'Float, same value', (SELECT sum(h) FROM (SELECT cityHash64(x, toFloat64(0)) AS h, count() FROM t_float GROUP BY h) SETTINGS force_optimize_projection = 1)
    = (SELECT sum(h) FROM (SELECT cityHash64(x, toFloat64(0)) AS h, count() FROM t_float GROUP BY h) SETTINGS optimize_use_projections = 0);
SELECT 'Float, other sign of zero', (SELECT sum(h) FROM (SELECT cityHash64(x, toFloat64(-0.0)) AS h, count() FROM t_float GROUP BY h) SETTINGS optimize_use_projections = 1)
    = (SELECT sum(h) FROM (SELECT cityHash64(x, toFloat64(-0.0)) AS h, count() FROM t_float GROUP BY h) SETTINGS optimize_use_projections = 0);
SELECT 'Float, other sign of zero, no projection';
SELECT count() FROM (SELECT cityHash64(x, toFloat64(-0.0)) AS h, count() FROM t_float GROUP BY h) SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_dynamic;
DROP TABLE t_float;

-- `JSON` and the shared variant of `Dynamic` are compared by the binary form of the value: the same constants match,
-- and `0.` and `-0.` do not.
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_shared;

CREATE TABLE t_json
(
    x UInt64,
    PROJECTION p (SELECT cityHash64(x % 10, '{"a":1}'::JSON) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_json SELECT number FROM numbers(1000);

SELECT 'JSON, same value', sum(c) FROM (SELECT cityHash64(x % 10, '{"a":1}'::JSON) AS h, count() AS c FROM t_json GROUP BY h) SETTINGS force_optimize_projection = 1;
SELECT 'JSON, other value, no projection';
SELECT count() FROM (SELECT cityHash64(x % 10, '{"a":2}'::JSON) AS h, count() FROM t_json GROUP BY h) SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

CREATE TABLE t_shared
(
    x UInt64,
    PROJECTION p (SELECT cityHash64(x % 10, CAST(0., 'Dynamic(max_types=0)')) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_shared SELECT number FROM numbers(1000);

SELECT 'shared Dynamic, same value', sum(c) FROM (SELECT cityHash64(x % 10, CAST(0., 'Dynamic(max_types=0)')) AS h, count() AS c FROM t_shared GROUP BY h) SETTINGS force_optimize_projection = 1;
SELECT 'shared Dynamic, other sign of zero, no projection';
SELECT count() FROM (SELECT cityHash64(x % 10, CAST(-0., 'Dynamic(max_types=0)')) AS h, count() FROM t_shared GROUP BY h) SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_json;
DROP TABLE t_shared;

-- `QBit` is compared by the binary form of the value, which has the bits of its floating point values.
SET allow_experimental_qbit_type = 1;
DROP TABLE IF EXISTS t_qbit;

CREATE TABLE t_qbit
(
    x UInt64,
    PROJECTION p (SELECT cityHash64(x % 10, CAST([1., 0.], 'QBit(Float64, 2)')) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_qbit SELECT number FROM numbers(1000);

SELECT 'QBit, same value', sum(c) FROM (SELECT cityHash64(x % 10, CAST([1., 0.], 'QBit(Float64, 2)')) AS h, count() AS c FROM t_qbit GROUP BY h) SETTINGS force_optimize_projection = 1;
SELECT 'QBit, other sign of zero, no projection';
SELECT count() FROM (SELECT cityHash64(x % 10, CAST([1., -0.], 'QBit(Float64, 2)')) AS h, count() FROM t_qbit GROUP BY h) SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_qbit;

-- The paths of `JSON` are compared one by one, so the order of the properties of nested objects does not matter.
DROP TABLE IF EXISTS t_nested_json;
DROP TABLE IF EXISTS t_shared_json;
DROP TABLE IF EXISTS t_shared_tz;

CREATE TABLE t_nested_json
(
    x UInt64,
    PROJECTION p (SELECT cityHash64(x % 10, '{"a":[{"b":1,"c":2}]}'::JSON) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_nested_json SELECT number FROM numbers(1000);

SELECT 'nested JSON, other order', sum(c) FROM (SELECT cityHash64(x % 10, '{"a":[{"c":2,"b":1}]}'::JSON) AS h, count() AS c FROM t_nested_json GROUP BY h) SETTINGS force_optimize_projection = 1;
SELECT 'nested JSON, other value, no projection';
SELECT count() FROM (SELECT cityHash64(x % 10, '{"a":[{"b":2,"c":1}]}'::JSON) AS h, count() FROM t_nested_json GROUP BY h) SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

CREATE TABLE t_shared_json
(
    x UInt64,
    PROJECTION p (SELECT cityHash64(x % 10, CAST('{"b":1,"c":2}'::JSON, 'Dynamic(max_types=0)')) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_shared_json SELECT number FROM numbers(1000);

SELECT 'JSON in shared Dynamic, other order', sum(c) FROM (SELECT cityHash64(x % 10, CAST('{"c":2,"b":1}'::JSON, 'Dynamic(max_types=0)')) AS h, count() AS c FROM t_shared_json GROUP BY h) SETTINGS force_optimize_projection = 1;

-- The binary form of the shared variant has no time zone of `DateTime`: the value of the projection was written in another
-- time zone, so the result must be the same as without the projection.
CREATE TABLE t_shared_tz
(
    x UInt64,
    PROJECTION p (SELECT toString(tuple(x % 10, CAST(toDateTime(0), 'Dynamic(max_types=0)'))) AS s, count() GROUP BY s)
)
ENGINE = MergeTree ORDER BY x
SETTINGS session_timezone = 'UTC';
INSERT INTO t_shared_tz SELECT number FROM numbers(1000) SETTINGS session_timezone = 'UTC';

SELECT 'DateTime in shared Dynamic, other session_timezone',
    (SELECT groupArraySorted(10)(s) FROM (SELECT toString(tuple(x % 10, CAST(toDateTime(0), 'Dynamic(max_types=0)'))) AS s, count() FROM t_shared_tz GROUP BY s) SETTINGS session_timezone = 'Asia/Kolkata', optimize_use_projections = 1)
    = (SELECT groupArraySorted(10)(s) FROM (SELECT toString(tuple(x % 10, CAST(toDateTime(0), 'Dynamic(max_types=0)'))) AS s, count() FROM t_shared_tz GROUP BY s) SETTINGS session_timezone = 'Asia/Kolkata', optimize_use_projections = 0);

DROP TABLE t_nested_json;
DROP TABLE t_shared_json;
DROP TABLE t_shared_tz;
