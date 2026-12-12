-- Searching a `DateTime` column with a time zone for a `Date32` constant compares both in their least supertype, a
-- `DateTime64` in the session time zone, so the `bloom_filter` index must probe that instant, not the date's midnight
-- in the column's time zone. The `m['k'] = <date>` path hashed the constant without converting it at all.
SET session_timezone = 'UTC';
SET use_skip_indexes = 1;

DROP TABLE IF EXISTS t_bf_date32_tz;

CREATE TABLE t_bf_date32_tz
(
    id UInt64,
    dt DateTime('Europe/Moscow'),
    arr Array(DateTime('Europe/Moscow')),
    mk Map(DateTime('Europe/Moscow'), UInt8),
    mv Map(String, DateTime('Europe/Moscow')),
    INDEX i_dt dt TYPE bloom_filter GRANULARITY 1,
    INDEX i_arr arr TYPE bloom_filter GRANULARITY 1,
    INDEX i_mk mapKeys(mk) TYPE bloom_filter GRANULARITY 1,
    INDEX i_mv mapValues(mv) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 4;

INSERT INTO t_bf_date32_tz SELECT number, toDateTime('2030-05-05 05:05:05', 'UTC') + number AS x, [x], map(x, 1), map('k', x) FROM numbers(40) WHERE number NOT IN (21, 30);
INSERT INTO t_bf_date32_tz SELECT 21, x, [x], map(x, 1), map('k', x) FROM (SELECT toDateTime('2024-01-02 00:00:00', 'UTC') AS x);
INSERT INTO t_bf_date32_tz SELECT 30, x, [x], map(x, 1), map('k', x) FROM (SELECT toDateTime('2024-01-05 00:00:00', 'Europe/Moscow') AS x);
INSERT INTO t_bf_date32_tz SELECT 40, x, [x], map(x, 1), map('other', x) FROM (SELECT toDateTime('2030-06-06 06:06:06', 'UTC') AS x);
OPTIMIZE TABLE t_bf_date32_tz FINAL;

SELECT count() FROM t_bf_date32_tz WHERE hasAny(arr, [toDate32('2024-01-02')]) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_bf_date32_tz WHERE hasAny(arr, [toDate32('2024-01-02')]);
SELECT count() FROM t_bf_date32_tz WHERE hasAll(arr, [toDate32('2024-01-02')]);
SELECT count() FROM t_bf_date32_tz WHERE has(arr, toDate32('2024-01-02'));
SELECT count() FROM t_bf_date32_tz WHERE indexOf(arr, toDate32('2024-01-02')) = 1;
SELECT count() FROM t_bf_date32_tz WHERE dt = toDate32('2024-01-02');
SELECT count() FROM t_bf_date32_tz WHERE has([toDate32('2024-01-02')], dt);
SELECT count() FROM t_bf_date32_tz WHERE mapContainsKey(mk, toDate32('2024-01-02'));
SELECT count() FROM t_bf_date32_tz WHERE mapContainsValue(mv, toDate32('2024-01-02'));
SELECT count() FROM t_bf_date32_tz WHERE mv['k'] = toDate32('2024-01-02');
SELECT count() FROM t_bf_date32_tz WHERE mv['k'] = toDate('2024-01-05');
-- A missing key yields `1970-01-01 00:00:00`, which equals this constant.
SELECT count() FROM t_bf_date32_tz WHERE mv['k'] = toDate32('1970-01-01');
SELECT count() FROM t_bf_date32_tz WHERE mv['k'] = toDateTime64('2024-01-02 00:00:00', 0, 'UTC');
-- A `Variant` or `Dynamic` constant holds the day number of its `Date` member without the type. Part pruning by
-- statistics still drops the row for such a `Date32` constant, so it is off for these two queries.
SELECT count() FROM t_bf_date32_tz WHERE dt = CAST(toDate32('2024-01-02') AS Dynamic) SETTINGS use_statistics_for_part_pruning = 0;
SELECT count() FROM t_bf_date32_tz WHERE dt = CAST(toDate32('2024-01-02') AS Variant(Date32, String)) SETTINGS use_statistics_for_part_pruning = 0;
SELECT count() FROM t_bf_date32_tz WHERE hasAny(arr, CAST([toDate('2024-01-05')] AS Dynamic));
SELECT count() FROM t_bf_date32_tz WHERE mv['k'] = CAST(toDate('2024-01-05') AS Dynamic);

DROP TABLE t_bf_date32_tz;

-- A `mapKeys` index probes the key, so it must decline whenever a missing key equals the constant.
DROP TABLE IF EXISTS t_bf_date32_tz_keys;

CREATE TABLE t_bf_date32_tz_keys
(
    id UInt64,
    mv Map(String, DateTime('Europe/Moscow')),
    mv32 Map(String, Date32),
    INDEX i_mv mapKeys(mv) TYPE bloom_filter GRANULARITY 1,
    INDEX i_mv32 mapKeys(mv32) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_bf_date32_tz_keys VALUES (1, {'other': '2024-01-01 00:00:00'}, {'other': '2024-01-01'});

SELECT count() FROM t_bf_date32_tz_keys WHERE mv['missing'] = toDate32('1970-01-01');
SELECT count() FROM t_bf_date32_tz_keys WHERE mv32['missing'] = toDate32('1970-01-01');

DROP TABLE t_bf_date32_tz_keys;

-- A `LowCardinality` element: the direct cast of `1970-01-01` to the Moscow time zone is clamped to the epoch.
SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS t_bf_date32_tz_lc;

CREATE TABLE t_bf_date32_tz_lc
(
    id UInt64,
    arr Array(LowCardinality(DateTime('Europe/Moscow'))),
    mk Map(LowCardinality(DateTime('Europe/Moscow')), UInt8),
    mv Map(String, LowCardinality(DateTime('Europe/Moscow'))),
    INDEX i_arr arr TYPE bloom_filter GRANULARITY 1,
    INDEX i_mk mapKeys(mk) TYPE bloom_filter GRANULARITY 1,
    INDEX i_mv mapValues(mv) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_bf_date32_tz_lc SELECT number, [x], map(x, 1), map('k', x) FROM (SELECT number, toDateTime(number * 86400, 'Europe/Moscow') AS x FROM numbers(16));

SELECT count() FROM t_bf_date32_tz_lc WHERE has(arr, toDate32('1970-01-01'));
SELECT count() FROM t_bf_date32_tz_lc WHERE indexOf(arr, toDate32('1970-01-01')) = 1;
SELECT count() FROM t_bf_date32_tz_lc WHERE mapContainsKey(mk, toDate32('1970-01-01'));
SELECT count() FROM t_bf_date32_tz_lc WHERE mapContainsValue(mv, toDate32('1970-01-01'));
-- The index still prunes: some, but not all, granules are selected.
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_bf_date32_tz_lc WHERE has(arr, toDate32('1970-01-01'))) WHERE explain LIKE '%Granules: %/%' AND toUInt64OrZero(extract(explain, 'Granules: (\d+)/')) > 0 AND toUInt64OrZero(extract(explain, 'Granules: (\d+)/')) < toUInt64OrZero(extract(explain, 'Granules: \d+/(\d+)'));
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_bf_date32_tz_lc WHERE mapContainsKey(mk, toDate32('1970-01-01'))) WHERE explain LIKE '%Granules: %/%' AND toUInt64OrZero(extract(explain, 'Granules: (\d+)/')) > 0 AND toUInt64OrZero(extract(explain, 'Granules: (\d+)/')) < toUInt64OrZero(extract(explain, 'Granules: \d+/(\d+)'));
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_bf_date32_tz_lc WHERE mapContainsValue(mv, toDate32('1970-01-01'))) WHERE explain LIKE '%Granules: %/%' AND toUInt64OrZero(extract(explain, 'Granules: (\d+)/')) > 0 AND toUInt64OrZero(extract(explain, 'Granules: (\d+)/')) < toUInt64OrZero(extract(explain, 'Granules: \d+/(\d+)'));

DROP TABLE t_bf_date32_tz_lc;
