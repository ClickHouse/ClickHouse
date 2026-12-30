-- Tags: no-parallel-replicas
-- no-parallel-replicas: the EXPLAIN checks read the local key analysis.
-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- force_primary_key_reverse_order: the EXPLAIN checks count the granules of an ascending key.

-- `IN (subquery)` casts the key into the subquery's type, while index analysis casts the subquery values into
-- the key type; when the first cast merges distinct keys the index must not prune.

SET session_timezone = 'UTC';
SET use_skip_indexes_on_data_read = 0;

-- An integer above 65535 is cast into a `Date` as a timestamp, so 19389 and 1675252801 are the same day.
CREATE TABLE t_u32 (x UInt32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_u32 VALUES (1), (19389), (1675252801);
SELECT count() FROM t_u32 WHERE x IN (SELECT toDate('2023-02-01'));
SELECT count() FROM t_u32 WHERE x NOT IN (SELECT toDate('2023-02-01'));
SELECT count() FROM t_u32 WHERE (x, x + 1) IN (SELECT toDate('2023-02-01'), 1675252802);
SELECT count() FROM t_u32 WHERE NOT ((x, x + 1) NOT IN (SELECT toDate('2023-02-01'), 1675252802));
SELECT count() FROM t_u32 WHERE x IN (SELECT CAST(true, 'SimpleAggregateFunction(any, Bool)'));

CREATE TABLE t_part (x UInt32) ENGINE = MergeTree PARTITION BY x ORDER BY tuple();
INSERT INTO t_part VALUES (1), (19389), (1675252801);
SELECT count() FROM t_part WHERE x IN (SELECT toDate('2023-02-01'));

CREATE TABLE t_hash (x UInt32) ENGINE = MergeTree PARTITION BY cityHash64(x) ORDER BY tuple();
INSERT INTO t_hash VALUES (1), (19389), (1675252801);
SELECT count() FROM t_hash WHERE x IN (SELECT toDate('2023-02-01'));

CREATE TABLE t_skip (x UInt32, INDEX i x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_skip VALUES (1), (19389), (1675252801);
SELECT count() FROM t_skip WHERE x IN (SELECT toDate('2023-02-01'));
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT x FROM t_skip WHERE x IN (SELECT toUInt64(19389))) WHERE explain ILIKE '%Granules: 1/3%';

CREATE TABLE t_stat (x UInt32, b String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_string_columns = 1, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = 'minmax';
INSERT INTO t_stat SETTINGS materialize_statistics_on_insert = 1 VALUES (1675252801, 'two');
SELECT count() FROM t_stat WHERE (x, b) IN (SELECT toDate('2023-02-01'), 'two') SETTINGS use_statistics_for_part_pruning = 1;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT b FROM t_stat WHERE (x, b) IN (SELECT toUInt64(1), 'two') SETTINGS use_statistics_for_part_pruning = 1) WHERE explain ILIKE '%Parts: 0/1%';

CREATE TABLE t_bool (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_bool VALUES (0), (2);
SELECT count() FROM t_bool WHERE x IN (SELECT true);

CREATE TABLE t_float (x Float64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_float VALUES (1.234), (2);
SELECT count() FROM t_float WHERE x IN (SELECT toDecimal32(1.23, 2));

-- The AST fuzzer shape: every day is cast into the midnight of a `Time`.
CREATE TABLE t_date (d Date) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_date VALUES (1), (2), (257);
SELECT count() FROM t_date WHERE d IN (SELECT toTime64OrZero('2018-04-19'));
SELECT count() FROM t_date WHERE d IN (SELECT toUInt8(1));

CREATE TABLE t_f32 (d DateTime('UTC')) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_f32 VALUES (1), (16777216), (16777217);
SELECT count() FROM t_f32 WHERE d IN (SELECT toFloat32(16777216));

CREATE TABLE t_dst (d DateTime('Europe/Berlin')) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_dst VALUES (1698539400), (1698543000), (1698546600);
SELECT count() FROM t_dst WHERE d IN (SELECT '2023-10-29 02:30:00');

CREATE TABLE t_apia (d Date) ENGINE = MergeTree PARTITION BY d ORDER BY tuple();
INSERT INTO t_apia VALUES ('2011-12-29'), ('2011-12-30'), ('2011-12-31');
SELECT count() FROM t_apia WHERE d IN (SELECT toDateTime('2011-12-31 00:00:00', 'Pacific/Apia'));

CREATE TABLE t_arr (a Array(UInt16)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_arr VALUES ([0]), ([2]);
SELECT count() FROM t_arr WHERE a IN (SELECT [true]);

-- Named tuples are cast by name: `a` becomes a `Date`, and an element that the set does not name is dropped.
CREATE TABLE t_named (k Tuple(a UInt32, b Date)) ENGINE = MergeTree PARTITION BY k ORDER BY k;
INSERT INTO t_named VALUES ((1, '2030-02-03')), ((19389, '2030-02-03')), ((1675252801, '2030-02-03'));
SELECT count() FROM t_named WHERE k IN (SELECT CAST((toDate('2030-02-03'), toDate('2023-02-01')), 'Tuple(b Date, a Date)'));
SELECT count() FROM t_named WHERE k IN (SELECT CAST(tuple(toDate('2030-02-03')), 'Tuple(b Date)'));

-- Formatting saturates an out-of-range `Date32` or `Time` and prints every nonzero `Bool` byte as `true`; `RowBinary` and `reinterpret` store them.
CREATE TABLE t_d32s (d Date32) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_d32s SELECT * FROM format(RowBinary, 'd Date32', unhex('A0C02C00A1C02C00A2C02C00'));
SELECT count() FROM t_d32s WHERE d IN (SELECT '9999-12-31');
CREATE TABLE t_time (t Time) ENGINE = MergeTree ORDER BY t SETTINGS index_granularity = 1;
INSERT INTO t_time SELECT * FROM format(RowBinary, 't Time', unhex('7FEE360080EE360081EE3600'));
SELECT count() FROM t_time WHERE t IN (SELECT '999:59:59');
CREATE TABLE t_boolb (b Bool) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1;
INSERT INTO t_boolb SELECT reinterpret(toUInt8(number), 'Bool') FROM numbers(3);
SELECT count() FROM t_boolb WHERE b IN (SELECT 'true');
-- A `SimpleAggregateFunction` over `Bool` inherits its text form, also when nested in another one.
CREATE TABLE t_safn (b SimpleAggregateFunction(any, SimpleAggregateFunction(any, Bool))) ENGINE = MergeTree ORDER BY cityHash64(b) SETTINGS index_granularity = 1;
INSERT INTO t_safn VALUES (0), (1), (2);
SELECT count() FROM t_safn WHERE b IN (SELECT 'true');

-- The cast into `String` tells `-0` from `0`, which the index holds as one value.
CREATE TABLE t_fz (x Float64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_fz VALUES (-0.), (0.), (1.);
SELECT count() FROM t_fz WHERE x IN (SELECT '0');
SELECT count() FROM t_fz WHERE x NOT IN (SELECT '0');

-- NaNs with different bits become one `Float32` NaN, or the same text, while `cityHash64` tells them apart.
CREATE TABLE t_nan (x Float64) ENGINE = MergeTree PARTITION BY cityHash64(x) ORDER BY tuple();
INSERT INTO t_nan SELECT reinterpretAsFloat64(arrayJoin([0x7ff8000000000000, 0x7ff8000000000001, 0xfff8000000000000, reinterpretAsUInt64(1.)]));
SELECT count() FROM t_nan WHERE x IN (SELECT toFloat32(nan));
SELECT count() FROM t_nan WHERE x IN (SELECT 'nan');
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT x FROM t_nan WHERE x IN (SELECT toFloat32(1))) WHERE explain ILIKE '%Parts: 1/4%';

-- A set whose cast merges nothing, or whose changed keys `IN` does not match, keeps pruning.
CREATE TABLE t_dt (d DateTime('UTC')) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_dt VALUES ('2023-02-01 00:00:00'), ('2023-02-03 13:00:00');
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT d FROM t_dt WHERE d IN (SELECT toDate('2023-02-01'))) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT d FROM t_dt WHERE d IN (SELECT toDateTime64('2023-02-01 00:00:00', 3, 'UTC'))) WHERE explain ILIKE '%Granules: 1/2%';
CREATE TABLE t_dt64 (d DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_dt64 VALUES ('2023-02-01 00:00:00'), ('2023-02-03 13:00:00');
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT d FROM t_dt64 WHERE d IN (SELECT toDateTime('2023-02-01 00:00:00', 'UTC'))) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT d FROM t_date WHERE d IN (SELECT toDate32('1970-01-02'))) WHERE explain ILIKE '%Granules: 1/3%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT d FROM t_date WHERE d IN (SELECT '1970-01-02')) WHERE explain ILIKE '%Granules: 1/3%';
CREATE TABLE t_dec (d Decimal(9, 1)) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_dec VALUES (1), (2);
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT d FROM t_dec WHERE d IN (SELECT 1)) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT d FROM t_dec WHERE d IN (SELECT toFloat64(1))) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT a FROM t_arr WHERE a IN (SELECT [toUInt8(0)])) WHERE explain ILIKE '%Granules: 1/2%';
CREATE TABLE t_enum (e Enum8('a' = 1, 'b' = 2)) ENGINE = MergeTree ORDER BY e SETTINGS index_granularity = 1;
INSERT INTO t_enum VALUES ('a'), ('b');
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT e FROM t_enum WHERE e IN (SELECT CAST('a', 'Enum8(''a'' = 1, ''b'' = 2, ''c'' = 3)'))) WHERE explain ILIKE '%Granules: 1/2%';
CREATE TABLE t_i64 (k Int64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_i64 VALUES (1), (5);
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT k FROM t_i64 WHERE k IN (SELECT CAST(1, 'Enum8(''a'' = 1)'))) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT k FROM t_i64 WHERE k IN (SELECT CAST(toInt64(1), 'Dynamic'))) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT k FROM t_i64 WHERE k IN (SELECT CAST(toInt64(1), 'Variant(Int64, String)'))) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT k FROM t_i64 WHERE k IN (SELECT '1')) WHERE explain ILIKE '%Granules: 1/2%';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT x FROM t_fz WHERE x IN (SELECT '0')) WHERE explain ILIKE '%Granules: 2/3%';
CREATE TABLE t_saf (id UInt8, v SimpleAggregateFunction(any, Bool), INDEX i v TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_saf VALUES (1, false), (2, true);
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_saf WHERE v IN (SELECT true)) WHERE explain ILIKE '%Granules: 1/2%';

DROP TABLE t_u32, t_part, t_hash, t_skip, t_stat, t_bool, t_float, t_date, t_f32, t_dst, t_apia, t_arr, t_named,
    t_d32s, t_time, t_boolb, t_safn, t_fz, t_nan, t_dt, t_dt64, t_dec, t_enum, t_i64, t_saf;
