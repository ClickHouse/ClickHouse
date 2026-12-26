-- toTimeZone over a Variant with a time zone that is constant only at execution, see #135456.

SET allow_suspicious_variant_types = 1, allow_nonconst_timezone_arguments = 1;
-- An explicit session time zone makes timeZone() a constant during analysis.
SET session_timezone = '';
-- With 0 the shard folds timeZone() itself and returns a different header.
SET prefer_localhost_replica = 1;

DROP TABLE IF EXISTS t_variant_tz_one;
DROP TABLE IF EXISTS t_variant_tz_one_null;
DROP TABLE IF EXISTS t_variant_tz_two;
DROP TABLE IF EXISTS t_variant_tz_column;

-- One alternative, no NULLs.
CREATE TABLE t_variant_tz_one (dt Variant(DateTime, DateTime('UTC'))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_variant_tz_one VALUES ('2001-02-16 20:38:40'::DateTime('UTC'));
SELECT DISTINCT toTimeZone(dt, timeZone()) AS r, toTypeName(r) FROM remote('127.0.0.1', currentDatabase(), t_variant_tz_one) LIMIT 10
SETTINGS to_timezone_requires_constant_timezone = 0;

-- One alternative and NULLs.
CREATE TABLE t_variant_tz_one_null (id UInt8, dt Variant(DateTime, DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_variant_tz_one_null VALUES (1, '2001-02-16 20:38:40'::DateTime('UTC')), (2, NULL);
SELECT id, toTimeZone(dt, timeZone()) AS r, toTypeName(r) FROM remote('127.0.0.1', currentDatabase(), t_variant_tz_one_null) ORDER BY id
SETTINGS to_timezone_requires_constant_timezone = 0;

-- Several alternatives.
CREATE TABLE t_variant_tz_two (id UInt8, dt Variant(DateTime('Etc/GMT-5'), DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_variant_tz_two VALUES (1, '2001-02-16 20:38:40'::DateTime('Etc/GMT-5')), (2, '2001-02-16 20:38:40'::DateTime('UTC'));
SELECT id, toTimeZone(dt, timeZone()) AS r, variantType(r) FROM remote('127.0.0.1', currentDatabase(), t_variant_tz_two) ORDER BY id
SETTINGS to_timezone_requires_constant_timezone = 0;

-- A time zone column, no distributed query.
CREATE TABLE t_variant_tz_column (id UInt8, dt Variant(DateTime('Etc/GMT-5'), DateTime('UTC')), tz String) ENGINE = Memory;
INSERT INTO t_variant_tz_column VALUES (1, '2001-02-16 20:38:40'::DateTime('Etc/GMT-5'), 'Asia/Tokyo'), (2, '2001-02-16 20:38:40'::DateTime('UTC'), 'America/Denver');
SELECT id, toTimeZone(dt, tz) AS r, variantType(r) FROM t_variant_tz_column ORDER BY id
SETTINGS to_timezone_requires_constant_timezone = 0;
SELECT id, toTimeZone(dt, tz) AS r, variantType(r) FROM t_variant_tz_column ORDER BY id; -- { serverError ILLEGAL_COLUMN }

DROP TABLE t_variant_tz_one;
DROP TABLE t_variant_tz_one_null;
DROP TABLE t_variant_tz_two;
DROP TABLE t_variant_tz_column;
