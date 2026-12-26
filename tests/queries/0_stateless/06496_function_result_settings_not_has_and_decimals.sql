SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0, session_timezone = 'UTC';

-- Midnight on January 2 in `Pacific/Kiritimati` is 10:00 on January 1 in `UTC`.
CREATE TABLE t_not_has (d Date32, dt DateTime('UTC')) ENGINE = MergeTree
ORDER BY (17 + notHas([dt], d)) SETTINGS index_granularity = 1;
INSERT INTO t_not_has VALUES ('2024-01-02', '2024-01-01 10:00:00');
SELECT 'notHas full scan', count() FROM t_not_has WHERE 17 + notHas([dt], d) = 17
SETTINGS session_timezone = 'Pacific/Kiritimati', use_primary_key = 0;
SELECT 'notHas', count() FROM t_not_has WHERE 17 + notHas([dt], d) = 17
SETTINGS session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_not_has;

-- Only the map key is compared. A timestamp in the value cannot change the result.
CREATE TABLE t_map (d Date, dt DateTime) ENGINE = MergeTree ORDER BY (17 + notHas(map(d, dt), d));
INSERT INTO t_map VALUES ('2024-01-01', 1704067200);
SELECT 'map key', count() FROM t_map WHERE 17 + notHas(map(d, dt), d) = 17
SETTINGS session_timezone = 'Asia/Tokyo', force_primary_key = 1;
DROP TABLE t_map;

-- Decimal comparisons with the same scale require no rescaling.
CREATE TABLE t_equal_scale (a Decimal(9, 2), b Decimal(9, 2)) ENGINE = MergeTree ORDER BY 17 + equals(a, b);
INSERT INTO t_equal_scale VALUES (1, 1), (1, 2);
SELECT 'equal scale', count() FROM t_equal_scale WHERE 17 + equals(a, b) = 18
SETTINGS force_primary_key = 1, decimal_check_overflow = 0;
DROP TABLE t_equal_scale;

-- Multiplying 500000000 by 10 wraps to 705032704 in `Int32` when overflow checking is disabled.
CREATE TABLE t_scaled (a Decimal(9, 0), b Decimal(9, 1)) ENGINE = MergeTree
ORDER BY 17 + equals(a, b) SETTINGS index_granularity = 1;
INSERT INTO t_scaled VALUES (500000000, 70503270.4);
SELECT 'different scales', count() FROM t_scaled WHERE 17 + equals(a, b) = 18 SETTINGS decimal_check_overflow = 0;
DROP TABLE t_scaled;

-- The only compatible alternative of `a + 1` is an integer.
CREATE TABLE t_integer (a Variant(UInt64, String)) ENGINE = MergeTree ORDER BY assumeNotNull(cityHash64(a + 1));
INSERT INTO t_integer SELECT CAST(number, 'Variant(UInt64, String)') FROM numbers(20);
SELECT 'integer alternative', count() FROM t_integer WHERE assumeNotNull(cityHash64(a + 1)) = cityHash64(toUInt64(6))
SETTINGS force_primary_key = 1, decimal_check_overflow = 0;
DROP TABLE t_integer;

-- A decimal alternative still needs the overflow setting.
CREATE TABLE t_decimal (a Variant(Decimal(9, 2), String)) ENGINE = MergeTree ORDER BY assumeNotNull(cityHash64(a + 1));
INSERT INTO t_decimal SELECT CAST(toDecimal32(5, 2), 'Variant(Decimal(9, 2), String)');
SELECT 'decimal alternative', count() FROM t_decimal WHERE assumeNotNull(cityHash64(a + 1)) = cityHash64(toDecimal32(6, 2))
SETTINGS force_primary_key = 1;
SELECT count() FROM t_decimal WHERE assumeNotNull(cityHash64(a + 1)) = cityHash64(toDecimal32(6, 2))
SETTINGS force_primary_key = 1, decimal_check_overflow = 0; -- { serverError INDEX_NOT_USED }
DROP TABLE t_decimal;
