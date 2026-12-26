SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0, optimize_read_in_order = 1;

-- Each field is compared to a field of the same type.
CREATE TABLE t_compare (a Tuple(Date, DateTime), b Tuple(Date, DateTime))
ENGINE = MergeTree ORDER BY (17 + equals(a, b)) SETTINGS index_granularity = 1;
INSERT INTO t_compare VALUES
    (('2024-01-01', 1704067200), ('2024-01-01', 1704067200)),
    (('2024-01-01', 1704067200), ('2024-01-02', 1704067200));
SELECT 'tuple key', count() FROM t_compare WHERE 17 + equals(a, b) = 18
SETTINGS force_primary_key = 1, session_timezone = 'Asia/Tokyo';
SELECT 'tuple order', countIf(explain LIKE '%Read type: InOrder%' OR explain LIKE '%Read type: InReverseOrder%')
FROM (EXPLAIN PLAN SELECT a FROM t_compare ORDER BY 17 + equals(a, b) LIMIT 1 SETTINGS session_timezone = 'Asia/Tokyo');
DROP TABLE t_compare;

-- Here the first pair of fields requires a conversion of the date to midnight in the session time zone.
CREATE TABLE t_mixed (a Tuple(Date32, UInt8), b Tuple(DateTime('UTC'), UInt8))
ENGINE = MergeTree ORDER BY (17 + equals(a, b)) SETTINGS index_granularity = 1;
INSERT INTO t_mixed VALUES (('2024-01-01', 1), (1704016800, 1));
SELECT 'mixed tuple', count() FROM t_mixed WHERE 17 + equals(a, b) = 18 SETTINGS session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_mixed;

-- `transform` looks up a date and returns a timestamp. No date is converted to a timestamp.
CREATE TABLE t_map_time (d Date, dt DateTime) ENGINE = MergeTree
ORDER BY transform(d, [toDate('2024-01-01')], [toDateTime(1704067200, 'UTC')], dt);
INSERT INTO t_map_time VALUES ('2024-01-01', 1704153600), ('2024-01-02', 1704153600);
SELECT 'transform order', countIf(explain LIKE '%Read type: InOrder%' OR explain LIKE '%Read type: InReverseOrder%')
FROM (EXPLAIN PLAN SELECT d FROM t_map_time
      ORDER BY transform(d, [toDate('2024-01-01')], [toDateTime(1704067200, 'UTC')], dt)
      LIMIT 1 SETTINGS session_timezone = 'Asia/Tokyo');
DROP TABLE t_map_time;

-- Without a fourth argument `d` is also the default value, which is converted to the result type.
CREATE TABLE t_default (d Date32) ENGINE = MergeTree
ORDER BY toUnixTimestamp(transform(d, [toDate32('2024-01-02')], [toDateTime(0, 'UTC')])) SETTINGS index_granularity = 1;
INSERT INTO t_default VALUES ('2024-01-01');
SELECT 'transform default', count() FROM t_default
WHERE toUnixTimestamp(transform(d, [toDate32('2024-01-02')], [toDateTime(0, 'UTC')])) = 1704016800
SETTINGS session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_default;

-- The accurate cast always returns `NULL` on overflow. The ordinary cast must still see the changed overflow mode.
CREATE TABLE t_accurate (n UInt64) ENGINE = MergeTree ORDER BY accurateCastOrNull(n, 'DateTime(\'UTC\')')
SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_accurate VALUES (1), (2), (4294967296);
SELECT 'accurate cast', count() FROM t_accurate WHERE accurateCastOrNull(n, 'DateTime(\'UTC\')') = toDateTime(1, 'UTC')
SETTINGS force_primary_key = 1, date_time_overflow_behavior = 'throw';
DROP TABLE t_accurate;

CREATE TABLE t_accurate_default (n UInt64) ENGINE = MergeTree ORDER BY accurateCastOrDefault(n, 'DateTime(\'UTC\')')
SETTINGS index_granularity = 1;
INSERT INTO t_accurate_default VALUES (1), (4294967296);
SELECT 'accurate cast default', count() FROM t_accurate_default WHERE accurateCastOrDefault(n, 'DateTime(\'UTC\')') = toDateTime(0, 'UTC')
SETTINGS force_primary_key = 1, date_time_overflow_behavior = 'throw';
DROP TABLE t_accurate_default;

CREATE TABLE t_cast (n UInt64) ENGINE = MergeTree ORDER BY CAST(n AS DateTime('UTC')) SETTINGS index_granularity = 1;
INSERT INTO t_cast VALUES (4294967296);
SELECT count() FROM t_cast WHERE CAST(n AS DateTime('UTC')) = toDateTime(1, 'UTC')
SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
DROP TABLE t_cast;
