-- A constant in a predicate must not match a key or skip index subexpression with a constant of another type
-- that has the same spelling: `toUInt128(1)` and `'1'` are both spelled `'1'`, and `cityHash64` returns another value for each.
-- Each query must return the same result as without the index.

DROP TABLE IF EXISTS t_pk;
DROP TABLE IF EXISTS t_skip;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, '1') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);

SELECT 'pk UInt128', count() FROM t_pk WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1));
SELECT 'pk Int128', count() FROM t_pk WHERE cityHash64(x, toInt128(1)) = cityHash64(toUInt64(1), toInt128(1));
SELECT 'pk UInt256', count() FROM t_pk WHERE cityHash64(x, toUInt256(1)) = cityHash64(toUInt64(1), toUInt256(1));
SELECT 'pk String', count() FROM t_pk WHERE cityHash64(x, '1') = cityHash64(toUInt64(1), '1');
SELECT 'pk String uses key', count() FROM t_pk WHERE cityHash64(x, '1') = cityHash64(toUInt64(1), '1') SETTINGS force_primary_key = 1;

SELECT 'pk enable_analyzer = 0', count() FROM t_pk WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1)) SETTINGS enable_analyzer = 0;

DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, '00000000-0000-0000-0000-000000000001') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk UUID', count() FROM t_pk
WHERE cityHash64(x, toUUID('00000000-0000-0000-0000-000000000001')) = cityHash64(toUInt64(1), toUUID('00000000-0000-0000-0000-000000000001'));
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, '1.5') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Decimal', count() FROM t_pk WHERE cityHash64(x, toDecimal32(1.5, 1)) = cityHash64(toUInt64(1), toDecimal32(1.5, 1));
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, 1.5) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Float32', count() FROM t_pk WHERE cityHash64(x, toFloat32(1.5)) = cityHash64(toUInt64(1), toFloat32(1.5));
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, -1) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Int64', count() FROM t_pk WHERE cityHash64(x, toInt64(-1)) = cityHash64(toUInt64(1), toInt64(-1));
SELECT 'pk Int8 uses key', count() FROM t_pk WHERE cityHash64(x, -1) = cityHash64(toUInt64(1), -1) SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, ['1']) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Array(UInt128)', count() FROM t_pk WHERE cityHash64(x, [toUInt128(1)]) = cityHash64(toUInt64(1), [toUInt128(1)]);
SELECT 'pk Array(String) uses key', count() FROM t_pk WHERE cityHash64(x, ['1']) = cityHash64(toUInt64(1), ['1']) SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY transform(x % 3, [0, 1, 2], [10, 20, 30], 0) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk array literal uses key', count() FROM t_pk WHERE transform(x % 3, [0, 1, 2], [10, 20, 30], 0) = 20 SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

CREATE TABLE t_skip
(
    x UInt64,
    INDEX i_set cityHash64(x, '1') TYPE set(0) GRANULARITY 1,
    INDEX i_minmax cityHash64(x, '1') TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_skip SELECT number FROM numbers(1000);

SELECT 'set', count() FROM t_skip WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1)) SETTINGS ignore_data_skipping_indices = 'i_minmax';
SELECT 'minmax', count() FROM t_skip WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1)) SETTINGS ignore_data_skipping_indices = 'i_set';
SELECT 'set uses index', count() FROM t_skip WHERE cityHash64(x, '1') = cityHash64(toUInt64(1), '1') SETTINGS ignore_data_skipping_indices = 'i_minmax', force_data_skipping_indices = 'i_set';

DROP TABLE t_skip;
