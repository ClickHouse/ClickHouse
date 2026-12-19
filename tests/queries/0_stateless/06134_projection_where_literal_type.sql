-- A projection with `WHERE` is used only when the query `WHERE` has the same constants, not only equal values:
-- a constant of another type is another argument, so `a + 1.0` is not `a + 1`.
-- https://github.com/ClickHouse/ClickHouse/issues/139691

SET optimize_use_projections = 1;
SET optimize_read_in_order = 0;
SET optimize_use_implicit_projections = 0;
-- A serialized plan loses the flag of a `UInt64` literal that fits `Int64` (https://github.com/ClickHouse/ClickHouse/issues/139474):
-- a plan-based replica does not match it with the projection literal, and fails on `if` of it.
SET parallel_replicas_plan_based = 0;

DROP TABLE IF EXISTS t_float;
DROP TABLE IF EXISTS t_float_agg;
DROP TABLE IF EXISTS t_bool;
DROP TABLE IF EXISTS t_str;
DROP TABLE IF EXISTS t_zero;
DROP TABLE IF EXISTS t_u64;
DROP TABLE IF EXISTS t_u64_agg;

-- `Float64` vs `UInt8`: for `a = 2^53`, `a + 1.0 = 2^53` holds and `a + 1 = 2^53` does not.
CREATE TABLE t_float (a Int64, b Int64, PROJECTION p (SELECT a, b WHERE a + 1 = 9007199254740992 ORDER BY b))
ENGINE = MergeTree ORDER BY a;
INSERT INTO t_float VALUES (0, 0), (9007199254740991, 1), (9007199254740992, 2);

SELECT 'float';
SELECT a, b FROM t_float WHERE a + 1.0 = 9007199254740992 ORDER BY b SETTINGS prefer_optimize_projection = 1;
SELECT a, b FROM t_float WHERE a + 1.0 = 9007199254740992 ORDER BY b SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT a, b FROM t_float WHERE a + 1 = 9007199254740992 ORDER BY b SETTINGS force_optimize_projection = 1;

-- The same for an aggregate projection.
CREATE TABLE t_float_agg (a Int64, b Int64, PROJECTION p (SELECT b, count() WHERE a + 1 = 9007199254740992 GROUP BY b))
ENGINE = MergeTree ORDER BY a;
INSERT INTO t_float_agg VALUES (0, 0), (9007199254740991, 1), (9007199254740992, 2);

SELECT 'float aggregate';
SELECT b, count() FROM t_float_agg WHERE a + 1.0 = 9007199254740992 GROUP BY b ORDER BY b SETTINGS prefer_optimize_projection = 1;
SELECT b, count() FROM t_float_agg WHERE a + 1.0 = 9007199254740992 GROUP BY b ORDER BY b SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT b, count() FROM t_float_agg WHERE a + 1 = 9007199254740992 GROUP BY b ORDER BY b SETTINGS force_optimize_projection = 1;

-- `Bool` vs `UInt8`: `concat('x', true)` is `xtrue`, `concat('x', 1)` is `x1`.
CREATE TABLE t_bool (s String, PROJECTION p (SELECT s WHERE concat(s, 1) > 'xt' ORDER BY s))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bool VALUES ('x'), ('y');

SELECT 'bool';
SELECT s FROM t_bool WHERE concat(s, true) > 'xt' ORDER BY s SETTINGS prefer_optimize_projection = 1;
SELECT s FROM t_bool WHERE concat(s, true) > 'xt' ORDER BY s SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT s FROM t_bool WHERE concat(s, 1) > 'xt' ORDER BY s SETTINGS force_optimize_projection = 1;

-- `String` vs `UInt8`: `'01'` is not `1`, and `''` is not a number at all.
CREATE TABLE t_str (s String, PROJECTION p (SELECT s WHERE concat(s, 1) = 'x01' ORDER BY s))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_str VALUES ('x'), ('x0');

SELECT 'string';
SELECT s FROM t_str WHERE concat(s, '01') = 'x01' ORDER BY s SETTINGS prefer_optimize_projection = 1;
SELECT s FROM t_str WHERE concat(s, '01') = 'x01' ORDER BY s SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT s FROM t_str WHERE concat(s, 1) = 'x01' ORDER BY s SETTINGS force_optimize_projection = 1;
SELECT s FROM t_str WHERE concat(s, '') = 'x01' ORDER BY s SETTINGS prefer_optimize_projection = 1;

-- `-0.` equals `0.`, but `divide` tells them apart.
CREATE TABLE t_zero (a Int64, PROJECTION p (SELECT a WHERE divide(a, -0.) > 0 ORDER BY a))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_zero VALUES (1), (-1);

SELECT 'zero';
SELECT a FROM t_zero WHERE divide(a, 0.) > 0 ORDER BY a SETTINGS prefer_optimize_projection = 1;
SELECT a FROM t_zero WHERE divide(a, 0.) > 0 ORDER BY a SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT a FROM t_zero WHERE divide(a, -0.) > 0 ORDER BY a SETTINGS force_optimize_projection = 1;

-- `UInt64` that fits `Int64` vs a `UInt64` cast: `if` gives `Int64` for the literal and `Variant(Int64, UInt64)` for the cast.
CREATE TABLE t_u64 (a Int64, PROJECTION p (SELECT a WHERE sipHash64(if(a % 2 = 1, a, 5607475129431807682)) % 3 = 1 ORDER BY a))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_u64 SELECT number FROM numbers(10);

SELECT 'u64';
SELECT a FROM t_u64 WHERE sipHash64(if(a % 2 = 1, a, toUInt64(5607475129431807682))) % 3 = 1 ORDER BY a SETTINGS prefer_optimize_projection = 1, use_variant_as_common_type = 1;
SELECT a FROM t_u64 WHERE sipHash64(if(a % 2 = 1, a, toUInt64(5607475129431807682))) % 3 = 1 ORDER BY a SETTINGS force_optimize_projection = 1, use_variant_as_common_type = 1; -- { serverError PROJECTION_NOT_USED }
SELECT a FROM t_u64 WHERE sipHash64(if(a % 2 = 1, a, 5607475129431807682)) % 3 = 1 ORDER BY a SETTINGS force_optimize_projection = 1;

-- The same for an aggregate projection.
CREATE TABLE t_u64_agg (a Int64, PROJECTION p (SELECT count() WHERE sipHash64(if(a % 2 = 1, a, 5607475129431807682)) % 3 = 1))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_u64_agg SELECT number FROM numbers(10);

SELECT 'u64 aggregate';
SELECT count() FROM t_u64_agg WHERE sipHash64(if(a % 2 = 1, a, toUInt64(5607475129431807682))) % 3 = 1 SETTINGS prefer_optimize_projection = 1, use_variant_as_common_type = 1;
SELECT count() FROM t_u64_agg WHERE sipHash64(if(a % 2 = 1, a, toUInt64(5607475129431807682))) % 3 = 1 SETTINGS force_optimize_projection = 1, use_variant_as_common_type = 1; -- { serverError PROJECTION_NOT_USED }
SELECT count() FROM t_u64_agg WHERE sipHash64(if(a % 2 = 1, a, 5607475129431807682)) % 3 = 1 SETTINGS force_optimize_projection = 1;

DROP TABLE t_float;
DROP TABLE t_float_agg;
DROP TABLE t_bool;
DROP TABLE t_str;
DROP TABLE t_zero;
DROP TABLE t_u64;
DROP TABLE t_u64_agg;
