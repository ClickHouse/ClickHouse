-- toDate/toDateTime on DateTime64/Date32 overflows for pre-epoch, post-2149, and
-- timezone-shifted boundary values, which broke partition pruning and silently
-- returned incomplete results

DROP TABLE IF EXISTS t_dt64_preepoch;

CREATE TABLE t_dt64_preepoch (
    project_id String,
    id String,
    timestamp DateTime64(3)
) ENGINE = MergeTree()
PARTITION BY toDate(timestamp)
ORDER BY (project_id, timestamp);

INSERT INTO t_dt64_preepoch VALUES ('p1', 'a', '2026-02-21 18:05:58.394');

SELECT 'DateTime64: without filter';
SELECT project_id, id FROM t_dt64_preepoch WHERE project_id = 'p1' AND id = 'a';

SELECT 'DateTime64: with pre-epoch filter';
SELECT project_id, id FROM t_dt64_preepoch WHERE project_id = 'p1' AND id = 'a' AND timestamp >= '1969-12-31 12:00:00';

SELECT 'DateTime64: with epoch filter';
SELECT project_id, id FROM t_dt64_preepoch WHERE project_id = 'p1' AND id = 'a' AND timestamp >= '1970-01-01 00:00:00';

DROP TABLE t_dt64_preepoch;

DROP TABLE IF EXISTS t_date32_preepoch;

CREATE TABLE t_date32_preepoch (
    id String,
    d Date32
) ENGINE = MergeTree()
PARTITION BY toDate(d)
ORDER BY id;

INSERT INTO t_date32_preepoch VALUES ('a', '2026-02-21');

SELECT 'Date32: without filter';
SELECT id FROM t_date32_preepoch WHERE id = 'a';

SELECT 'Date32: with pre-epoch filter';
SELECT id FROM t_date32_preepoch WHERE id = 'a' AND d >= '1969-12-31';

DROP TABLE t_date32_preepoch;

DROP TABLE IF EXISTS t_dt64_upper;

CREATE TABLE t_dt64_upper (
    id UInt8,
    ts DateTime64(0)
) ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY id;

INSERT INTO t_dt64_upper VALUES (1, '2149-06-07 00:00:00');

SELECT 'DateTime64 upper: data beyond Date max, filter at boundary';
SELECT id FROM t_dt64_upper WHERE ts >= '2149-06-06 00:00:00';

SELECT 'DateTime64 upper: data beyond Date max, filter also beyond';
SELECT id FROM t_dt64_upper WHERE ts >= '2149-06-07 00:00:00';

DROP TABLE t_dt64_upper;

DROP TABLE IF EXISTS t_date32_upper;

CREATE TABLE t_date32_upper (
    id UInt8,
    d Date32
) ENGINE = MergeTree()
PARTITION BY toDate(d)
ORDER BY id;

INSERT INTO t_date32_upper VALUES (1, '2299-12-31');

SELECT 'Date32 upper: data beyond Date max';
SELECT id FROM t_date32_upper WHERE d >= '2149-06-06';

DROP TABLE t_date32_upper;

-- timezone-shifted overflow

DROP TABLE IF EXISTS t_dt64_tz;

CREATE TABLE t_dt64_tz (
    id UInt8,
    ts DateTime64(0, 'UTC')
) ENGINE = MergeTree()
PARTITION BY toDate(ts, 'America/Adak')
ORDER BY id;

INSERT INTO t_dt64_tz VALUES (1, '1970-01-02 00:00:00');

SELECT 'DateTime64 timezone shift: pre-epoch after tz conversion';
SELECT id FROM t_dt64_tz WHERE ts >= '1970-01-01 00:00:00';

DROP TABLE t_dt64_tz;

DROP TABLE IF EXISTS t_dt64_todatetime;

CREATE TABLE t_dt64_todatetime (
    id UInt8,
    ts DateTime64
) ENGINE = MergeTree()
PARTITION BY toDateTime(ts)
ORDER BY id;

INSERT INTO t_dt64_todatetime VALUES (1, '2026-02-21 00:00:00');

SELECT 'toDateTime(DateTime64): pre-epoch filter';
SELECT groupArray(id) FROM t_dt64_todatetime WHERE ts >= '1969-12-31 12:00:00';

DROP TABLE t_dt64_todatetime;

DROP TABLE IF EXISTS test;
CREATE TABLE test (id UInt8, ts DateTime64(0))
ENGINE=MergeTree PARTITION BY toUnixTimestamp(ts) ORDER BY id;
INSERT INTO test VALUES (1, '2026-02-21 10:00:00');

SELECT id FROM test WHERE ts >= '1969-12-31 12:00:00';
DROP TABLE IF EXISTS test;

CREATE TABLE test (id UInt8, ts DateTime64(0))
ENGINE=MergeTree PARTITION BY toUnixTimestamp(ts) ORDER BY id;
INSERT INTO test VALUES (1, '2026-02-21 10:00:00');

SELECT id FROM test WHERE ts >= '2107-01-01 00:00:00';
DROP TABLE IF EXISTS test;

DROP TABLE IF EXISTS test_d32_uint32;
CREATE TABLE test_d32_uint32 (id UInt8, d Date32)
ENGINE = MergeTree PARTITION BY toUnixTimestamp(d) ORDER BY id;
INSERT INTO test_d32_uint32 VALUES (1, '2026-02-21');
SELECT 'date32_pre_epoch';
SELECT count() FROM test_d32_uint32 WHERE d >= '1960-01-01';
DROP TABLE test_d32_uint32;

DROP TABLE IF EXISTS test_time64_uint32;
CREATE TABLE test_time64_uint32 (id UInt8, t Time64(0))
ENGINE = MergeTree PARTITION BY toUnixTimestamp(t) ORDER BY id;
INSERT INTO test_time64_uint32 VALUES (1, '10:00:00');
SELECT 'time64_negative';
SELECT count() FROM test_time64_uint32 WHERE t >= '-01:00:00';
DROP TABLE test_time64_uint32;

-- A key such as `toDate(ts)` stores the wrapped value of an argument outside the result range
-- (`toDate('1969-12-31 12:00:00')` is `2149-06-06`), so a range constant must not be pushed through it.
-- `count()` goes through index analysis, `countIf` reads every row: the two must be equal.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_wrap_order_date, t_wrap_partition_date, t_wrap_date32, t_wrap_order_datetime, t_wrap_cast_date, t_wrap_lcn_date32, t_wrap_equality, t_wrap_datetime;

CREATE TABLE t_wrap_order_date (ts DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY toDate(ts) SETTINGS index_granularity = 1;
CREATE TABLE t_wrap_partition_date (ts DateTime64(3, 'UTC')) ENGINE = MergeTree PARTITION BY toDate(ts) ORDER BY tuple();
CREATE TABLE t_wrap_date32 (d Date32) ENGINE = MergeTree ORDER BY toDate(d) SETTINGS index_granularity = 1;
CREATE TABLE t_wrap_order_datetime (ts DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY toDateTime(ts) SETTINGS index_granularity = 1;
CREATE TABLE t_wrap_cast_date (ts DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY CAST(ts AS Date) SETTINGS index_granularity = 1;
CREATE TABLE t_wrap_lcn_date32 (id UInt8, d LowCardinality(Nullable(Date32))) ENGINE = MergeTree PARTITION BY toDate(d) ORDER BY id SETTINGS allow_nullable_key = 1;

-- In `t_wrap_date32` and `t_wrap_order_datetime` the wrapped key of the `2200` row sorts between the other two.
INSERT INTO t_wrap_order_date VALUES ('1969-12-31 12:00:00'), ('1970-01-01 12:00:00');
INSERT INTO t_wrap_partition_date VALUES ('1969-12-31 12:00:00'), ('1970-01-01 12:00:00');
INSERT INTO t_wrap_date32 VALUES ('2000-01-01'), ('2200-01-01'), ('2030-01-01');
INSERT INTO t_wrap_order_datetime VALUES ('2000-01-01 00:00:00'), ('2200-01-01 12:00:00'), ('2080-01-01 00:00:00');
INSERT INTO t_wrap_cast_date VALUES ('1969-12-31 12:00:00'), ('1970-01-01 12:00:00');
INSERT INTO t_wrap_lcn_date32 VALUES (1, '2299-12-31');

SELECT 'wrapping keys';
SELECT count() FROM t_wrap_order_date WHERE ts <= '1970-01-02 00:00:00';
SELECT countIf(ts <= '1970-01-02 00:00:00') FROM t_wrap_order_date;
SELECT count() FROM t_wrap_partition_date WHERE ts <= '1970-01-02 00:00:00';
SELECT countIf(ts <= '1970-01-02 00:00:00') FROM t_wrap_partition_date;
SELECT count() FROM t_wrap_date32 WHERE d >= '2100-01-01';
SELECT countIf(d >= '2100-01-01') FROM t_wrap_date32;
SELECT count() FROM t_wrap_order_datetime WHERE ts >= '2100-01-01 00:00:00';
SELECT countIf(ts >= '2100-01-01 00:00:00') FROM t_wrap_order_datetime;
SELECT count() FROM t_wrap_cast_date WHERE ts <= '1970-01-02 00:00:00';
SELECT countIf(ts <= '1970-01-02 00:00:00') FROM t_wrap_cast_date;
SELECT count() FROM t_wrap_lcn_date32 WHERE d >= '2149-06-06';
SELECT countIf(d >= '2149-06-06') FROM t_wrap_lcn_date32;

-- Equality still uses the key: the constant goes through the same conversion as the stored keys.
CREATE TABLE t_wrap_equality (ts DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY toDate(ts) SETTINGS index_granularity = 1;
INSERT INTO t_wrap_equality SELECT toDateTime64('2026-01-01 12:00:00', 3, 'UTC') + INTERVAL number DAY FROM numbers(10);
SELECT count() FROM t_wrap_equality WHERE ts = '2026-01-05 12:00:00' SETTINGS force_primary_key = 1;

-- A `DateTime` argument cannot wrap, so a range constant is still pushed through `toDate`.
CREATE TABLE t_wrap_datetime (dt DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(dt) SETTINGS index_granularity = 1;
INSERT INTO t_wrap_datetime SELECT toDateTime('2026-01-01 12:00:00', 'UTC') + INTERVAL number DAY FROM numbers(10);
SELECT count() FROM t_wrap_datetime WHERE dt >= '2026-01-08 00:00:00' SETTINGS force_primary_key = 1;

DROP TABLE t_wrap_order_date, t_wrap_partition_date, t_wrap_date32, t_wrap_order_datetime, t_wrap_cast_date, t_wrap_lcn_date32, t_wrap_equality, t_wrap_datetime;
