-- A signed integer is rounded in its own type, so with a negative scale the result wraps around at the limits of the type:
-- `round(toInt8(-128), -1)` is 126. The rounding functions are not monotonic there, and neither the analysis of indexes
-- nor reading in the order of the key may take them for monotonic. `identity` hides the function from both.

DROP TABLE IF EXISTS t_rounding_int8;
CREATE TABLE t_rounding_int8 (j Int8) ENGINE = MergeTree ORDER BY j SETTINGS index_granularity = 2;
INSERT INTO t_rounding_int8 SELECT number - 128 FROM numbers(256);

SELECT 'the values at the limits';
SELECT j, round(j, -1), floor(j, -1), ceil(j, -1), trunc(j, -1) FROM t_rounding_int8 WHERE j IN (-128, -121, -120, 120, 121, 127) ORDER BY j;

SELECT 'a filter: with the key, and without it';
SELECT count() FROM t_rounding_int8 WHERE round(j, -1) > 120;
SELECT count() FROM t_rounding_int8 WHERE identity(round(j, -1)) > 120;
SELECT count() FROM t_rounding_int8 WHERE floor(j, -1) > 120;
SELECT count() FROM t_rounding_int8 WHERE identity(floor(j, -1)) > 120;
SELECT count() FROM t_rounding_int8 WHERE ceil(j, -1) < -120;
SELECT count() FROM t_rounding_int8 WHERE identity(ceil(j, -1)) < -120;
SELECT count() FROM t_rounding_int8 WHERE ceil(j, -2) = -56;
SELECT count() FROM t_rounding_int8 WHERE identity(ceil(j, -2)) = -56;
SELECT count() FROM t_rounding_int8 WHERE round(j, -1) = -126 AND j > 0;
SELECT count() FROM t_rounding_int8 WHERE identity(round(j, -1)) = -126 AND j > 0;

SELECT 'the order: with the key, and without it';
SELECT j, floor(j, -1) AS x FROM t_rounding_int8 ORDER BY x, j LIMIT 3;
SELECT j, identity(floor(j, -1)) AS x FROM t_rounding_int8 ORDER BY x, j LIMIT 3;
SELECT j, ceil(j, -1) AS x FROM t_rounding_int8 ORDER BY x DESC, j DESC LIMIT 3;
SELECT j, identity(ceil(j, -1)) AS x FROM t_rounding_int8 ORDER BY x DESC, j DESC LIMIT 3;


SELECT '`floor` cannot wrap around at the maximum, `ceil` at the minimum: the key is used there';
SELECT count() FROM t_rounding_int8 WHERE floor(j, -1) = 120 SETTINGS force_primary_key = 1;
SELECT count() FROM t_rounding_int8 WHERE identity(floor(j, -1)) = 120;
SELECT count() FROM t_rounding_int8 WHERE ceil(j, -1) = -120 SETTINGS force_primary_key = 1;
SELECT count() FROM t_rounding_int8 WHERE identity(ceil(j, -1)) = -120;

DROP TABLE t_rounding_int8;

DROP TABLE IF EXISTS t_rounding_int64;
CREATE TABLE t_rounding_int64 (j Int64) ENGINE = MergeTree ORDER BY j SETTINGS index_granularity = 2;
INSERT INTO t_rounding_int64 VALUES (-9223372036854775808), (-9223372036854775807), (-50), (-40), (-30), (-20), (5), (15), (9223372036854775806), (9223372036854775807);

SELECT 'Int64';
SELECT count() FROM t_rounding_int64 WHERE floor(j, -1) > 100;
SELECT count() FROM t_rounding_int64 WHERE identity(floor(j, -1)) > 100;
SELECT count() FROM t_rounding_int64 WHERE ceil(j, -1) < -100;
SELECT count() FROM t_rounding_int64 WHERE identity(ceil(j, -1)) < -100;
SELECT floor(j, -1) AS x FROM t_rounding_int64 ORDER BY x LIMIT 3;
SELECT identity(floor(j, -1)) AS x FROM t_rounding_int64 ORDER BY x LIMIT 3;


SELECT '`trunc` rounds towards zero and never wraps around: it is monotonic everywhere, and the order of the key is used for it';
SELECT trunc(j, -1) AS x FROM t_rounding_int64 ORDER BY x LIMIT 3;
SELECT identity(trunc(j, -1)) AS x FROM t_rounding_int64 ORDER BY x LIMIT 3;
SELECT trunc(j, -1) AS x FROM t_rounding_int64 ORDER BY x DESC LIMIT 3;
SELECT identity(trunc(j, -1)) AS x FROM t_rounding_int64 ORDER BY x DESC LIMIT 3;
SELECT count() FROM t_rounding_int64 WHERE trunc(j, -1) > 100;
SELECT count() FROM t_rounding_int64 WHERE identity(trunc(j, -1)) > 100;
-- Whether the read is in the order of the key, forward or reverse: 1 for `trunc`, 0 for `floor`, whose range is not known here.
SELECT countIf(explain LIKE '%Read type: In%Order%') FROM (EXPLAIN indexes = 1 SELECT trunc(j, -1) AS x FROM t_rounding_int64 ORDER BY x LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, enable_parallel_replicas = 0);
SELECT countIf(explain LIKE '%Read type: In%Order%') FROM (EXPLAIN indexes = 1 SELECT floor(j, -1) AS x FROM t_rounding_int64 ORDER BY x LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, enable_parallel_replicas = 0);

DROP TABLE t_rounding_int64;

SELECT 'away from the limits the key is still used';
DROP TABLE IF EXISTS t_rounding_key;
CREATE TABLE t_rounding_key (j Int32, u UInt8) ENGINE = MergeTree ORDER BY j SETTINGS index_granularity = 8192;
INSERT INTO t_rounding_key SELECT number - 500, number % 256 FROM numbers(1000);
SELECT count() FROM t_rounding_key WHERE floor(j, -1) = 50 SETTINGS force_primary_key = 1;
SELECT count() FROM t_rounding_key WHERE round(j, -2) = -300 SETTINGS force_primary_key = 1;
SELECT count() FROM t_rounding_key WHERE ceil(j) = 7 SETTINGS force_primary_key = 1;
DROP TABLE t_rounding_key;

SELECT 'an unsigned integer does not wrap around, its result is the largest multiple of the scale';
DROP TABLE IF EXISTS t_rounding_uint8;
CREATE TABLE t_rounding_uint8 (u UInt8) ENGINE = MergeTree ORDER BY u SETTINGS index_granularity = 2;
INSERT INTO t_rounding_uint8 SELECT number FROM numbers(256);
SELECT count() FROM t_rounding_uint8 WHERE ceil(u, -1) = 250 SETTINGS force_primary_key = 1;
SELECT count() FROM t_rounding_uint8 WHERE identity(ceil(u, -1)) = 250;
SELECT count() FROM t_rounding_uint8 WHERE round(u, -2) >= 200 SETTINGS force_primary_key = 1;
SELECT count() FROM t_rounding_uint8 WHERE identity(round(u, -2)) >= 200;
DROP TABLE t_rounding_uint8;
