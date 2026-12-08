-- With `allow_time_zone_dependent_functions_in_keys = 0`, a function whose result depends on a time zone other than UTC
-- is not allowed in the keys and the skip indices of a `MergeTree` table: the default time zone can be changed
-- in the configuration, and the rules of a time zone are updated in new releases.
-- The check does not look at what the default time zone currently is.

-- `MODIFY ORDER BY` below appends to the sorting key, which is refused when the randomized setting makes it descending.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_tz;

SELECT 'allowed by default';
CREATE TABLE t_tz (t DateTime, INDEX idx toHour(t) TYPE set(24)) ENGINE = MergeTree PARTITION BY toYYYYMM(t) ORDER BY toStartOfHour(t);
DROP TABLE t_tz;
CREATE TABLE t_tz (t DateTime('Europe/Amsterdam')) ENGINE = MergeTree PARTITION BY toYYYYMM(t) ORDER BY toDate(t);
DROP TABLE t_tz;

SET allow_time_zone_dependent_functions_in_keys = 0;

SELECT 'the default time zone';
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree PARTITION BY toYYYYMM(t) ORDER BY t; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toStartOfHour(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime64(3)) ENGINE = MergeTree ORDER BY toStartOfDay(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toMonday(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toWeek(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toStartOfInterval(t, INTERVAL 1 DAY); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY dateTrunc('day', t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime, INDEX idx toHour(t) TYPE set(24)) ENGINE = MergeTree ORDER BY t; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t Nullable(DateTime)) ENGINE = MergeTree ORDER BY toStartOfHour(t) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t Array(DateTime)) ENGINE = MergeTree ORDER BY arrayMap(x -> toStartOfHour(x), t); -- { serverError BAD_ARGUMENTS }

SELECT 'conversions in the default time zone';
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toDate(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY CAST(t AS Date); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY t::Date32; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toString(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY CAST(t AS String); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t Array(DateTime)) ENGINE = MergeTree ORDER BY CAST(t AS Array(Date)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Date) ENGINE = MergeTree ORDER BY toDateTime(d); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Date) ENGINE = MergeTree ORDER BY CAST(d AS DateTime); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Date) ENGINE = MergeTree ORDER BY toStartOfDay(d); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Date) ENGINE = MergeTree ORDER BY toUnixTimestamp(d); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (s String) ENGINE = MergeTree ORDER BY toDateTime(s); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (s String) ENGINE = MergeTree ORDER BY parseDateTimeBestEffort(s); -- { serverError BAD_ARGUMENTS }

SELECT 'an explicit time zone other than UTC';
CREATE TABLE t_tz (t DateTime('Europe/Amsterdam')) ENGINE = MergeTree ORDER BY toStartOfDay(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime('Europe/Amsterdam')) ENGINE = MergeTree ORDER BY toDate(t); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime('UTC')) ENGINE = MergeTree ORDER BY toStartOfDay(t, 'Europe/Amsterdam'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(t, 'Asia/Kolkata'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toYYYYMM(t, 'America/New_York'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime('UTC')) ENGINE = MergeTree ORDER BY toStartOfInterval(t, INTERVAL 1 DAY, 'Europe/Amsterdam'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Date) ENGINE = MergeTree ORDER BY toDateTime(d, 'Europe/Amsterdam'); -- { serverError BAD_ARGUMENTS }

SELECT 'intervals and formatting';
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY addDays(t, 1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY t + INTERVAL 1 MONTH; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY INTERVAL 1 YEAR + t; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY t - INTERVAL 1 WEEK; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime('Europe/Amsterdam')) ENGINE = MergeTree ORDER BY subtractMonths(t, 1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Date) ENGINE = MergeTree ORDER BY d + INTERVAL 1 HOUR; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Date) ENGINE = MergeTree ORDER BY addSeconds(d, 1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY formatDateTime(t, '%Y-%m'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (t DateTime('UTC')) ENGINE = MergeTree ORDER BY formatDateTime(t, '%Y-%m', 'Europe/Amsterdam'); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_tz (t DateTime, d Date, u DateTime('UTC'))
ENGINE = MergeTree
ORDER BY (t + INTERVAL 1 HOUR, addSeconds(t, 5), t - 60, subtractMinutes(t, 1), d + INTERVAL 1 MONTH, addDays(d, 1), d + 1, u + INTERVAL 1 DAY, addMonths(u, 1), formatDateTime(u, '%Y-%m'), formatDateTime(t, '%Y-%m', 'UTC'));
DROP TABLE t_tz;

SELECT 'a point in time itself';
CREATE TABLE t_tz (t DateTime, t64 DateTime64(3), z DateTime('Europe/Amsterdam'))
ENGINE = MergeTree ORDER BY (t, t64, z, toUnixTimestamp(t), toInt64(t), toDateTime(z), CAST(t AS DateTime('Europe/Amsterdam')), toDateTime64(t, 3), toUInt32(z));
DROP TABLE t_tz;

SELECT 'UTC and fixed offsets';
CREATE TABLE t_tz (t DateTime('UTC'), t64 DateTime64(3, 'UTC'), INDEX idx toHour(t) TYPE set(24))
ENGINE = MergeTree PARTITION BY toYYYYMM(t)
ORDER BY (toStartOfHour(t), toDate(t64), toMonday(t), toWeek(t), toStartOfInterval(t, INTERVAL 15 MINUTE), dateTrunc('month', t64), CAST(t AS Date), toString(t), t::String);
DROP TABLE t_tz;
CREATE TABLE t_tz (t DateTime, z DateTime('Etc/GMT-3'))
ENGINE = MergeTree PARTITION BY toYYYYMM(t, 'UTC')
ORDER BY (toStartOfHour(t, 'UTC'), toDate(t, 'Etc/GMT+5'), toStartOfDay(z), toDate(z), toStartOfInterval(t, INTERVAL 1 DAY, 'UTC'), toString(t, 'UTC'), toDateTime(toDate(t, 'UTC'), 'UTC'));
DROP TABLE t_tz;

SELECT 'dates without a point in time';
CREATE TABLE t_tz (d Date, d32 Date32, INDEX idx toDayOfWeek(d) TYPE set(7))
ENGINE = MergeTree PARTITION BY toYYYYMM(d)
ORDER BY (toMonday(d), toStartOfMonth(d32), toYear(d), toWeek(d), toStartOfInterval(d, INTERVAL 1 MONTH), dateTrunc('year', d), toString(d), toUInt16(d), toDate32(d), CAST(d AS Date32), toDate(toUInt16(d)));
DROP TABLE t_tz;

SELECT 'Variant and Dynamic';
SET allow_suspicious_variant_types = 1;
CREATE TABLE t_tz (v Variant(DateTime, DateTime('UTC'))) ENGINE = MergeTree ORDER BY CAST(v AS Date) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (v Variant(DateTime('UTC'), DateTime('Europe/Amsterdam'))) ENGINE = MergeTree ORDER BY CAST(toStartOfDay(v) AS Nullable(DateTime('UTC'))) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (v Variant(DateTime('UTC'), Date)) ENGINE = MergeTree ORDER BY CAST(toStartOfDay(v) AS Nullable(DateTime('UTC'))) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (v Variant(DateTime, String)) ENGINE = MergeTree ORDER BY toString(v) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Dynamic) ENGINE = MergeTree ORDER BY CAST(d AS Nullable(Date)) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Dynamic) ENGINE = MergeTree ORDER BY CAST(toStartOfDay(d) AS Nullable(DateTime('UTC'))) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_tz (v Variant(DateTime('UTC'), DateTime64(3, 'UTC')), w Variant(DateTime('UTC'), String))
ENGINE = MergeTree ORDER BY (CAST(v AS Nullable(Date)), CAST(toStartOfDay(v) AS Nullable(DateTime('UTC'))), CAST(w AS Nullable(Date))) SETTINGS allow_nullable_key = 1;
DROP TABLE t_tz;
-- An explicit time zone is taken into account for a `Dynamic` argument as well. The result is cast to a number:
-- a `CAST` of a `Dynamic` to `DateTime` depends on `cast_string_to_date_time_mode`, because the value can be a `String`.
CREATE TABLE t_tz (d Dynamic) ENGINE = MergeTree ORDER BY (CAST(toStartOfDay(d, 'UTC') AS Nullable(Int64)), CAST(toYYYYMM(d, 'UTC') AS Nullable(UInt32))) SETTINGS allow_nullable_key = 1;
DROP TABLE t_tz;
CREATE TABLE t_tz (d Dynamic) ENGINE = MergeTree ORDER BY CAST(toStartOfDay(d, 'Europe/Amsterdam') AS Nullable(DateTime('UTC'))) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
-- The functions with an overload resolver of their own: the stability is taken from the function built for an alternative.
CREATE TABLE t_tz (v Variant(DateTime, DateTime('UTC'))) ENGINE = MergeTree ORDER BY CAST(dateTrunc('day', v) AS Nullable(Int64)) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (v Variant(DateTime, DateTime('UTC'))) ENGINE = MergeTree ORDER BY CAST(toStartOfInterval(v, INTERVAL 1 DAY) AS Nullable(Int64)) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Dynamic) ENGINE = MergeTree ORDER BY CAST(dateTrunc('day', d) AS Nullable(Int64)) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (d Dynamic) ENGINE = MergeTree ORDER BY CAST(toStartOfInterval(d, INTERVAL 1 DAY) AS Nullable(Int64)) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (v Variant(DateTime('UTC'), Date)) ENGINE = MergeTree ORDER BY (CAST(dateTrunc('month', v) AS Nullable(Int64)), CAST(toStartOfInterval(v, INTERVAL 1 MONTH) AS Nullable(Int64))) SETTINGS allow_nullable_key = 1;
DROP TABLE t_tz;
SET allow_suspicious_variant_types = 0;

SELECT 'constant arguments';
-- The calls with constant arguments are folded into constants, but the stored definition calls them again when the table is loaded.
CREATE TABLE t_tz (n UInt64) ENGINE = MergeTree ORDER BY n % toHour(toDateTime(1700000000)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tz (n UInt64) ENGINE = MergeTree ORDER BY n % toHour(toDateTime(1700000000, 'UTC'));
DROP TABLE t_tz;

SELECT 'a constant NULL time zone';
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toString(t, CAST(NULL AS Nullable(String))) SETTINGS allow_nullable_key = 1;
DROP TABLE t_tz;
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toString(t, CAST('UTC' AS Nullable(String))) SETTINGS allow_nullable_key = 1;
DROP TABLE t_tz;
CREATE TABLE t_tz (t DateTime) ENGINE = MergeTree ORDER BY toString(t, CAST('Europe/Amsterdam' AS Nullable(String))) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }

SELECT 'ALTER';
CREATE TABLE t_tz (t DateTime, u DateTime('UTC')) ENGINE = MergeTree ORDER BY t;
ALTER TABLE t_tz ADD INDEX idx toHour(t) TYPE set(24); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_tz ADD INDEX idx toHour(u) TYPE set(24);
ALTER TABLE t_tz ADD COLUMN v DateTime, MODIFY ORDER BY (t, toStartOfDay(v)); -- { serverError BAD_ARGUMENTS }
SET allow_time_zone_dependent_functions_in_keys = 1;
ALTER TABLE t_tz ADD COLUMN v DateTime, MODIFY ORDER BY (t, toStartOfDay(v));
SET allow_time_zone_dependent_functions_in_keys = 0;

SELECT 'an existing table is loaded and altered';
DETACH TABLE t_tz;
ATTACH TABLE t_tz;
ALTER TABLE t_tz ADD COLUMN x UInt8;
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_tz';
SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_tz';

DROP TABLE t_tz;
