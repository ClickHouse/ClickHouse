-- Validation and error cases for ASOF JOIN ... TOLERANCE.

DROP TABLE IF EXISTS t_ts;
DROP TABLE IF EXISTS t_int;
DROP TABLE IF EXISTS t_f64;
DROP TABLE IF EXISTS t_dec;
DROP TABLE IF EXISTS t_u8;
DROP TABLE IF EXISTS t_dt;
DROP TABLE IF EXISTS t_date;
DROP TABLE IF EXISTS t_enum;
DROP TABLE IF EXISTS t_bool;

CREATE TABLE t_ts (s UInt32, t DateTime64(3)) ENGINE = Memory;
CREATE TABLE t_int (s UInt32, t Int64) ENGINE = Memory;
CREATE TABLE t_f64 (s UInt32, t Float64) ENGINE = Memory;
CREATE TABLE t_dec (s UInt32, t Decimal64(2)) ENGINE = Memory;
CREATE TABLE t_u8 (s UInt32, t UInt8) ENGINE = Memory;
CREATE TABLE t_dt (s UInt32, t DateTime) ENGINE = Memory;
CREATE TABLE t_date (s UInt32, t Date) ENGINE = Memory;
CREATE TABLE t_enum (s UInt32, t Enum8('a' = 1, 'b' = 10)) ENGINE = Memory;
CREATE TABLE t_bool (s UInt32, t Bool) ENGINE = Memory;

-- Non-constant expressions
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE rand(5); -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE l.s; -- { serverError INVALID_JOIN_ON_EXPRESSION }

-- Non-ASOF joins and unsupported algorithm
SELECT count() FROM t_int AS l CROSS JOIN t_int AS r TOLERANCE 5; -- { serverError SYNTAX_ERROR }
SELECT count() FROM t_int AS l, t_int AS r TOLERANCE 5; -- { serverError SYNTAX_ERROR }
SELECT count() FROM t_int AS l PASTE JOIN t_int AS r TOLERANCE 5; -- { serverError SYNTAX_ERROR }
SELECT * FROM t_int AS l JOIN t_int AS r ON l.s = r.s TOLERANCE 5; -- { serverError SYNTAX_ERROR }
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 5 SECOND SETTINGS join_algorithm = 'full_sorting_merge'; -- { serverError NOT_IMPLEMENTED }

-- Negative, NaN, Inf, NULL, and invalid tolerance types
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE -5; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL -5 SECOND; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_f64 AS l ASOF JOIN t_f64 AS r ON l.s = r.s AND l.t >= r.t TOLERANCE nan; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_f64 AS l ASOF JOIN t_f64 AS r ON l.s = r.s AND l.t >= r.t TOLERANCE inf; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE NULL; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_int AS l ASOF JOIN t_int AS r ON l.s = r.s AND l.t >= r.t TOLERANCE true; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_int AS l ASOF JOIN t_int AS r ON l.s = r.s AND l.t >= r.t TOLERANCE toDate('2024-01-01'); -- { serverError INVALID_JOIN_ON_EXPRESSION }

-- Non-fixed interval and type/resolution mismatches
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 1 MONTH; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_int AS l ASOF JOIN t_int AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 5 SECOND; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 1 MICROSECOND; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_int AS l ASOF JOIN t_int AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 0.5; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_dec AS l ASOF JOIN t_dec AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 1.555; -- { serverError INVALID_JOIN_ON_EXPRESSION }

-- Domain overflows and unsupported ASOF key types
SELECT count() FROM t_u8 AS l ASOF JOIN t_u8 AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 1000; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_dt AS l ASOF JOIN t_dt AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 4294967296; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_date AS l ASOF JOIN t_date AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 70000 DAY; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_ts AS l ASOF JOIN t_ts AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 9223372036854775807 SECOND; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_enum AS l ASOF JOIN t_enum AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 10; -- { serverError INVALID_JOIN_ON_EXPRESSION }
SELECT count() FROM t_bool AS l ASOF JOIN t_bool AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 1; -- { serverError INVALID_JOIN_ON_EXPRESSION }

DROP TABLE t_ts;
DROP TABLE t_int;
DROP TABLE t_f64;
DROP TABLE t_dec;
DROP TABLE t_u8;
DROP TABLE t_dt;
DROP TABLE t_date;
DROP TABLE t_enum;
DROP TABLE t_bool;
