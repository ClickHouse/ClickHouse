-- Tags: no-fasttest
-- no-fasttest: lowerUTF8 and upperUTF8 need ICU

-- `f` is idempotent if f(f(x)) = f(x), and an involution if f(f(x)) = x. The setting enables three optimizations based on it:
-- f(f(x)) is replaced with f(x) or x, `f(x) = c` is analyzed as `x = f(c)` for an involution, and is false for an idempotent
-- function if f(c) != c.

SET explain_query_plan_default = 'legacy', enable_analyzer = 1;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, optimize_use_implicit_projections = 0;
SET use_query_condition_cache = 0, use_skip_indexes_on_data_read = 0, use_statistics_for_part_pruning = 0;
SET session_timezone = 'UTC';

DROP VIEW IF EXISTS legacy_least_view;
DROP VIEW IF EXISTS lower_keys_view;
DROP VIEW IF EXISTS keys_view;
DROP TABLE IF EXISTS disjunction_functions;
DROP TABLE IF EXISTS disjunction_partitioned;
DROP TABLE IF EXISTS disjunction_set;
DROP TABLE IF EXISTS disjunction;
DROP TABLE IF EXISTS special;
DROP TABLE IF EXISTS reverse_keys;
DROP TABLE IF EXISTS lower_keys;
DROP TABLE IF EXISTS keys;
DROP TABLE IF EXISTS ints;
DROP TABLE IF EXISTS strings;

CREATE TABLE strings (s String) ENGINE = Memory;
INSERT INTO strings SELECT concat(char(number % 256), char(intDiv(number, 256)), 'aZ') FROM numbers(65536);
INSERT INTO strings SELECT arrayJoin([
    '', 'a', 'Hello, wORLD  x', '  both  ', 'xxaxx', 'ab\0\0', '\0ab', 'ПРИВЕТ мир', 'ß', 'İstanbul', 'ŉ', 'ΑΣ', 'ΑΣ Σ', 'ᾳ', 'ﬀ', 'é中😀', '\xFF\xFEA\xC3',
    'http://www.Example.com:80/path?q', 'example.com', 'www.www.a.b', '//a.b', 'a b.c', 'user@host.com', 'HTTPS://ClickHouse.com', 'a.b/c', '.', '..', 'a.']);

-- The values next to all powers of two, and therefore next to the limits of all types.
CREATE TABLE ints (i Int256) ENGINE = Memory;
INSERT INTO ints
SELECT arrayJoin([p - 1, p, p + 1, -p - 1, -p, -p + 1])
FROM (SELECT bitShiftLeft(toInt256(1), number) AS p FROM numbers(255));

SELECT '-- The number of values for which the property does not hold';
SET optimize_idempotent_and_involutive_functions = 0;

SELECT
    countIf(reverse(reverse(s)) != s) AS reverse,
    countIf(reverse(reverse(f)) != f) AS reverse_fixed,
    countIf(bitNot(bitNot(s)) != s) AS bitNot,
    countIf(bitNot(bitNot(f)) != f) AS bitNot_fixed,
    countIf(bitXor(bitXor(f, toFixedString('key', 8)), toFixedString('key', 8)) != f) AS bitXor_fixed,
    countIf(lower(lower(s)) != lower(s)) AS lower,
    countIf(lower(lower(f)) != lower(f)) AS lower_fixed,
    countIf(upper(upper(s)) != upper(s)) AS upper,
    countIf(upper(upper(f)) != upper(f)) AS upper_fixed,
    countIf(initcap(initcap(s)) != initcap(s)) AS initcap,
    countIf(initcap(initcap(f)) != initcap(f)) AS initcap_fixed,
    countIf(initcapUTF8(initcapUTF8(s)) != initcapUTF8(s)) AS initcapUTF8,
    countIf(lowerUTF8(lowerUTF8(s)) != lowerUTF8(s)) AS lowerUTF8,
    countIf(upperUTF8(upperUTF8(s)) != upperUTF8(s)) AS upperUTF8,
    countIf(toValidUTF8(toValidUTF8(s)) != toValidUTF8(s)) AS toValidUTF8,
    countIf(domain(domain(s)) != domain(s)) AS domain,
    countIf(trimLeft(trimLeft(s)) != trimLeft(s)) AS trimLeft,
    countIf(trimRight(trimRight(s)) != trimRight(s)) AS trimRight,
    countIf(trimBoth(trimBoth(s)) != trimBoth(s)) AS trimBoth,
    countIf(trimBoth(trimBoth(s, 'aZx'), 'aZx') != trimBoth(s, 'aZx')) AS trimBoth_characters,
    countIf(toString(toString(s)) != toString(s)) AS toString
FROM (SELECT s, toFixedString(left(s, 8), 8) AS f FROM strings)
FORMAT Vertical;

SELECT
    countIf(negate(negate(i8)) != i8) AS negate_Int8,
    countIf(negate(negate(i64)) != i64) AS negate_Int64,
    countIf(negate(negate(i)) != i) AS negate_Int256,
    countIf(toString(negate(negate(f32))) != toString(f32)) AS negate_Float32,
    countIf(toString(negate(negate(f64))) != toString(f64)) AS negate_Float64,
    countIf(negate(negate(d)) != d) AS negate_Decimal,
    countIf(bitNot(bitNot(i8)) != i8) AS bitNot_Int8,
    countIf(bitNot(bitNot(u64)) != u64) AS bitNot_UInt64,
    countIf(byteSwap(byteSwap(i8)) != i8) AS byteSwap_Int8,
    countIf(byteSwap(byteSwap(u64)) != u64) AS byteSwap_UInt64,
    countIf(bitXor(bitXor(i64, 1234567), 1234567) != i64) AS bitXor_Int64,
    countIf(abs(abs(i8)) != abs(i8)) AS abs_Int8,
    countIf(abs(abs(i)) != abs(i)) AS abs_Int256,
    countIf(toString(abs(abs(f64))) != toString(abs(f64))) AS abs_Float64,
    countIf(abs(abs(d)) != abs(d)) AS abs_Decimal,
    countIf(least(least(i64, 100), 100) != least(i64, 100)) AS least_Int64,
    countIf(toString(greatest(greatest(f64, 0.5), 0.5)) != toString(greatest(f64, 0.5))) AS greatest_Float64,
    countIf(greatest(greatest(d, toDecimal64(1, 2)), toDecimal64(1, 2)) != greatest(d, toDecimal64(1, 2))) AS greatest_Decimal,
    countIf(least(least(toString(i), '5'), '5') != least(toString(i), '5')) AS least_String,
    countIf(floor(floor(i8)) != floor(i8)) AS floor_Int8,
    countIf(round(round(i64, 2), 2) != round(i64, 2)) AS round_Int64,
    countIf(floor(floor(u64, -3), -3) != floor(u64, -3)) AS floor_UInt64_negative_scale,
    countIf(ceil(ceil(u64, -3), -3) != ceil(u64, -3)) AS ceil_UInt64_negative_scale,
    countIf(round(round(u64, -3), -3) != round(u64, -3)) AS round_UInt64_negative_scale,
    countIf(roundBankers(roundBankers(u64, -3), -3) != roundBankers(u64, -3)) AS roundBankers_UInt64_negative_scale,
    countIf(trunc(trunc(i64, -3), -3) != trunc(i64, -3)) AS trunc_Int64_negative_scale,
    countIf(trunc(trunc(d, 1), 1) != trunc(d, 1)) AS trunc_Decimal,
    countIf(toString(floor(floor(f64))) != toString(floor(f64))) AS floor_Float64,
    countIf(toString(ceil(ceil(f64))) != toString(ceil(f64))) AS ceil_Float64,
    countIf(toString(trunc(trunc(f64))) != toString(trunc(f64))) AS trunc_Float64,
    countIf(toString(round(round(f64))) != toString(round(f64))) AS round_Float64,
    countIf(toString(roundBankers(roundBankers(f64))) != toString(roundBankers(f64))) AS roundBankers_Float64,
    countIf(toInt8(toInt8(i)) != toInt8(i)) AS toInt8,
    countIf(toUInt128(toUInt128(i)) != toUInt128(i)) AS toUInt128,
    countIf(toString(toFloat32(toFloat32(i))) != toString(toFloat32(i))) AS toFloat32,
    countIf(toString(toBFloat16(toBFloat16(i))) != toString(toBFloat16(i))) AS toBFloat16,
    countIf(toString(toString(i)) != toString(i)) AS toString,
    countIf(CAST(CAST(i AS UInt16) AS UInt16) != CAST(i AS UInt16)) AS cast
FROM
(
    SELECT
        i, toInt8(i) AS i8, toInt64(i) AS i64, toUInt64(i) AS u64, toDecimal64(toInt32(i), 2) / 100 AS d,
        arrayJoin([reinterpretAsFloat64(toUInt64(i)), i64 / 100, i64 / 8]) AS f64,
        arrayJoin([reinterpretAsFloat32(toUInt32(i)), toFloat32(i64 / 100)]) AS f32
    FROM ints
)
FORMAT Vertical;

SELECT
    countIf(arrayReverse(arrayReverse(a)) != a) AS arrayReverse,
    countIf(reverse(reverse(a)) != a) AS reverse_array,
    countIf(reverse(reverse(t)) != t) AS reverse_tuple,
    countIf(arraySort(arraySort(a)) != arraySort(a)) AS arraySort,
    countIf(arrayReverseSort(arrayReverseSort(a)) != arrayReverseSort(a)) AS arrayReverseSort,
    countIf(arrayDistinct(arrayDistinct(a)) != arrayDistinct(a)) AS arrayDistinct,
    countIf(round(round(x, 2), 2) != round(x, 2)) AS round,
    countIf(roundBankers(roundBankers(x, 2), 2) != roundBankers(x, 2)) AS roundBankers,
    countIf(toDecimal32(toDecimal32(x, 3), 3) != toDecimal32(x, 3)) AS toDecimal32,
    countIf(toDecimal128(toDecimal128(x, 3), 3) != toDecimal128(x, 3)) AS toDecimal128,
    countIf(toUUID(toUUID(uuid)) != toUUID(uuid)) AS toUUID,
    countIf(toIPv4(toIPv4(ip4)) != toIPv4(ip4)) AS toIPv4,
    countIf(toIPv6(toIPv6(ip4)) != toIPv6(ip4)) AS toIPv6
FROM
(
    SELECT
        number / 7 AS x, [number % 3, number % 5, number % 7, number % 2] AS a, (number % 3, number % 5) AS t,
        toString(reinterpretAsUUID(toString(number))) AS uuid, IPv4NumToString(toUInt32(number * 4294967)) AS ip4
    FROM numbers(1000)
)
FORMAT Vertical;

SELECT
    countIf(toMonday(toMonday(d)) != toMonday(d)) AS toMonday,
    countIf(toStartOfMonth(toStartOfMonth(d)) != toStartOfMonth(d)) AS toStartOfMonth,
    countIf(toStartOfQuarter(toStartOfQuarter(d)) != toStartOfQuarter(d)) AS toStartOfQuarter,
    countIf(toStartOfYear(toStartOfYear(d)) != toStartOfYear(d)) AS toStartOfYear,
    countIf(toStartOfISOYear(toStartOfISOYear(d)) != toStartOfISOYear(d)) AS toStartOfISOYear,
    countIf(toLastDayOfMonth(toLastDayOfMonth(d)) != toLastDayOfMonth(d)) AS toLastDayOfMonth,
    countIf(toDate(toDate(d)) != toDate(d)) AS toDate
FROM (SELECT toDate(number) AS d FROM numbers(65536))
FORMAT Vertical;

-- All values of Date32. Without the setting, the result is Date, and the property is not claimed.
SELECT
    countIf(toMonday(toMonday(d)) != toMonday(d)) AS toMonday,
    countIf(toStartOfMonth(toStartOfMonth(d)) != toStartOfMonth(d)) AS toStartOfMonth,
    countIf(toStartOfQuarter(toStartOfQuarter(d)) != toStartOfQuarter(d)) AS toStartOfQuarter,
    countIf(toStartOfYear(toStartOfYear(d)) != toStartOfYear(d)) AS toStartOfYear,
    countIf(toStartOfISOYear(toStartOfISOYear(d)) != toStartOfISOYear(d)) AS toStartOfISOYear,
    countIf(toLastDayOfMonth(toLastDayOfMonth(d)) != toLastDayOfMonth(d)) AS toLastDayOfMonth,
    countIf(toDate32(toDate32(d)) != toDate32(d)) AS toDate32,
    max(toLastDayOfMonth(d)) AS max
FROM (SELECT toDate32('1900-01-01') + number AS d FROM numbers(146097))
SETTINGS enable_extended_results_for_datetime_functions = 1
FORMAT Vertical;

SELECT
    countIf(toStartOfDay(toStartOfDay(t)) != toStartOfDay(t)) AS toStartOfDay,
    countIf(toStartOfDay(toStartOfDay(t, 'Asia/Kathmandu'), 'Asia/Kathmandu') != toStartOfDay(t, 'Asia/Kathmandu')) AS toStartOfDay_time_zone,
    countIf(toStartOfHour(toStartOfHour(t)) != toStartOfHour(t)) AS toStartOfHour,
    countIf(toStartOfFifteenMinutes(toStartOfFifteenMinutes(t)) != toStartOfFifteenMinutes(t)) AS toStartOfFifteenMinutes,
    countIf(toStartOfTenMinutes(toStartOfTenMinutes(t)) != toStartOfTenMinutes(t)) AS toStartOfTenMinutes,
    countIf(toStartOfFiveMinutes(toStartOfFiveMinutes(t)) != toStartOfFiveMinutes(t)) AS toStartOfFiveMinutes,
    countIf(toStartOfMinute(toStartOfMinute(t)) != toStartOfMinute(t)) AS toStartOfMinute,
    countIf(timeSlot(timeSlot(t)) != timeSlot(t)) AS timeSlot,
    countIf(toMonday(toMonday(t)) != toMonday(t)) AS toMonday,
    countIf(toDateTime(toDateTime(t)) != toDateTime(t)) AS toDateTime,
    countIf(toDateTime64(toDateTime64(t, 3), 3) != toDateTime64(t, 3)) AS toDateTime64
FROM (SELECT toDateTime(number * 65537 + number % 7, 'America/St_Johns') AS t FROM numbers(65535))
FORMAT Vertical;

SET optimize_idempotent_and_involutive_functions = 1;

CREATE TABLE keys
(
    s String, n UInt64, h UInt8, i Int8, ns Nullable(String), ls LowCardinality(String), lns LowCardinality(Nullable(String)),
    INDEX n_minmax n TYPE minmax GRANULARITY 1,
    INDEX h_minmax h TYPE minmax GRANULARITY 1,
    INDEX ns_bloom ns TYPE bloom_filter GRANULARITY 1,
    INDEX ls_bloom ls TYPE bloom_filter GRANULARITY 1,
    INDEX lns_bloom lns TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY s
SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO keys SELECT 'k' || leftPad(toString(number), 5, '0') AS s, number, number >= 10000, number, s, s, s FROM numbers(20000);

CREATE TABLE lower_keys (s String) ENGINE = MergeTree ORDER BY lower(s) SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi';
INSERT INTO lower_keys SELECT upper(s) FROM keys;
CREATE TABLE reverse_keys (s String) ENGINE = MergeTree ORDER BY reverse(s) SETTINGS index_granularity = 1000, index_granularity_bytes = '10Mi';
INSERT INTO reverse_keys SELECT s FROM keys;

CREATE VIEW keys_view AS SELECT lower(s) AS l, reverse(s) AS r, trimBoth(s, 'k') AS t FROM keys;
CREATE VIEW lower_keys_view AS SELECT lower(s) AS l FROM lower_keys;
CREATE VIEW legacy_least_view AS SELECT least(x, '5') AS l FROM (SELECT arrayJoin([NULL, '3', '7']) AS x) SETTINGS least_greatest_legacy_null_behavior = 1;

SELECT '-- Nested calls: the number of calls in the plan';
SELECT 'idempotent', count() FROM (EXPLAIN actions = 1 SELECT lower(l) FROM keys_view SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION lower%';
SELECT 'idempotent, 3 calls', count() FROM (EXPLAIN actions = 1 SELECT lower(lower(l)) FROM keys_view SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION lower%';
SELECT 'idempotent, the inner call is used too', count() FROM (EXPLAIN actions = 1 SELECT lower(l), l FROM keys_view SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION lower%';
SELECT 'idempotent, in a filter', count() FROM (EXPLAIN actions = 1 SELECT l FROM keys_view WHERE lower(l) = 'k00123' SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION lower%';
SELECT 'idempotent, LowCardinality', count() FROM (EXPLAIN actions = 1 SELECT lower(l) FROM (SELECT lower(ls) AS l FROM keys)) WHERE explain ILIKE '%FUNCTION lower%';
SELECT 'idempotent, initcapUTF8', count() FROM (EXPLAIN actions = 1 SELECT initcapUTF8(i) FROM (SELECT initcapUTF8(s) AS i FROM keys)) WHERE explain ILIKE '%FUNCTION initcapUTF8%';
SELECT 'idempotent, the type changes', count() FROM (EXPLAIN actions = 1 SELECT abs(a) FROM (SELECT abs(i) AS a FROM keys)) WHERE explain ILIKE '%FUNCTION abs%';
SELECT 'idempotent, a constant', count() FROM (EXPLAIN actions = 1 SELECT trimBoth(t, 'k') FROM keys_view SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION trimBoth%';
SELECT 'involution', count() FROM (EXPLAIN actions = 1 SELECT reverse(r) FROM keys_view SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION reverse%';
SELECT 'involution, 3 calls', count() FROM (EXPLAIN actions = 1 SELECT reverse(reverse(r)) FROM keys_view SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION reverse%';
SELECT 'involution, Nullable', count() FROM (EXPLAIN actions = 1 SELECT reverse(r) FROM (SELECT reverse(ns) AS r FROM keys)) WHERE explain ILIKE '%FUNCTION reverse%';
SELECT 'involution, LowCardinality(Nullable)', count() FROM (EXPLAIN actions = 1 SELECT reverse(r) FROM (SELECT reverse(lns) AS r FROM keys)) WHERE explain ILIKE '%FUNCTION reverse%';
SELECT 'idempotent, a join key', count() FROM (EXPLAIN actions = 1 SELECT count() FROM (SELECT lower(s) AS l FROM keys) AS a JOIN reverse_keys AS b ON lower(a.l) = b.s SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION lower%';
-- With parallel replicas, the calls are merged only in the local plan. The remote plan has one call here and one inside the view.
SELECT 'idempotent, parallel replicas', count() FROM (EXPLAIN actions = 1 SELECT lower(l) FROM keys_view SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0) WHERE explain ILIKE '%FUNCTION lower%';
SELECT 'not changed: other constants', count() FROM (EXPLAIN actions = 1 SELECT trimBoth(t, '0') FROM keys_view SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%FUNCTION trimBoth%';
SELECT 'not changed: other captured settings', count() FROM (EXPLAIN actions = 1 SELECT least(l, '5') FROM legacy_least_view) WHERE explain ILIKE '%FUNCTION least%';
SELECT 'not changed: not idempotent', count() FROM (EXPLAIN actions = 1 SELECT cutWWW(cutWWW(s)) FROM keys) WHERE explain ILIKE '%FUNCTION cutWWW%';
SELECT 'not changed: round of BFloat16', count() FROM (EXPLAIN actions = 1 SELECT round(round(toBFloat16(n), 2), 2) FROM keys) WHERE explain ILIKE '%FUNCTION round(%';
SELECT 'not changed: roundBankers of BFloat16', count() FROM (EXPLAIN actions = 1 SELECT roundBankers(roundBankers(toBFloat16(n), 2), 2) FROM keys) WHERE explain ILIKE '%FUNCTION roundBankers(%';
SELECT 'not changed: the setting', count() FROM (EXPLAIN actions = 1 SELECT lower(l) FROM keys_view SETTINGS enable_parallel_replicas = 0, optimize_idempotent_and_involutive_functions = 0) WHERE explain ILIKE '%FUNCTION lower%';

SELECT least(l, '5') FROM legacy_least_view;
SELECT lower(l), reverse(r), reverse(reverse(r)), trimBoth(t, '0'), toTypeName(lower(l)) FROM keys_view WHERE lower(l) = 'k00120';
SELECT abs(a), toTypeName(abs(a)) FROM (SELECT abs(i) AS a, i FROM keys) WHERE i = -128 LIMIT 1;

-- For floats, a second call with a scale can return another value: floor(0.29, 2) = 0.28. The second call is removed.
SELECT
    countIf(floor(floor(number / 1000., 2), 2) != floor(number / 1000., 2)) AS floor,
    countIf(ceil(ceil(number / 1000., 2), 2) != ceil(number / 1000., 2)) AS ceil,
    countIf(trunc(trunc(number / 1000., 2), 2) != trunc(number / 1000., 2)) AS trunc
FROM numbers(1000);

-- A second call with a scale changes many `BFloat16` values, so it is kept.
SELECT count() FROM numbers(1) WHERE round(round(toBFloat16(number + 1.06), 2), 2) = 1.0390625;
SELECT count() FROM numbers(1) WHERE roundBankers(roundBankers(toBFloat16(number + 1.06), 2), 2) = 1.0390625;

SELECT '-- Index analysis: the granules that are left after each index';
SELECT 'involution, =', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(s) = '32100k') WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, the constant is on the left', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE '32100k' = reverse(s)) WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, IN', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(s) IN ('32100k', '99991k', 'x')) WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, numbers of other types', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE bitXor(n, 7) = 5.) WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, !=', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE bitXor(h, 3) != 2) WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, NOT =', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE NOT (bitXor(h, 3) = 2)) WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, NOT IN', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE bitXor(h, 3) NOT IN (2)) WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, Nullable', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(ns) = '32100k') WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, LowCardinality', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(ls) IN ('32100k')) WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, LowCardinality(Nullable)', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(lns) = '32100k') WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution, an index on the function', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM reverse_keys WHERE reverse(s) = '32100k') WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution of an idempotent function', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM lower_keys WHERE reverse(lower(s)) = '32100k') WHERE explain ILIKE '%Granules: %/%';
SELECT 'involution of an idempotent function, impossible', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM lower_keys WHERE reverse(lower(s)) = '32100K') WHERE explain ILIKE '%Granules: %/%';
SELECT 'idempotent, impossible', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE lower(s) = 'K00123') WHERE explain ILIKE '%Granules: %/%';
SELECT 'idempotent, impossible IN', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE lower(s) IN ('K00123', 'A')) WHERE explain ILIKE '%Granules: %/%';
SELECT 'idempotent, impossible or possible', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE lower(s) = 'K00123' OR s = 'k00123') WHERE explain ILIKE '%Granules: %/%';
SELECT 'idempotent, possible', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE lower(s) = 'k00123') WHERE explain ILIKE '%Granules: %/%';
SELECT 'idempotent, a part of the set is possible', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM lower_keys WHERE lower(s) IN ('k00123', 'K10123', 'K15123')) WHERE explain ILIKE '%Granules: %/%';
SELECT 'nested, an index on the function', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM lower_keys_view WHERE lower(l) = 'k00123') WHERE explain ILIKE '%Granules: %/%';
SELECT 'not used: the order', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(s) < '2') WHERE explain ILIKE '%Granules: %/%';
SELECT 'not used: an inexact constant', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE bitXor(n, 7) = 5.5) WHERE explain ILIKE '%Granules: %/%';
SELECT 'not used: a large set', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(s) IN (arrayMap(x -> reverse('k' || leftPad(toString(x), 5, '0')), range(1001)))) WHERE explain ILIKE '%Granules: %/%';
SELECT 'not used: the setting', groupArray(extract(explain, '\\d+/\\d+')) FROM (EXPLAIN indexes = 1 SELECT * FROM keys WHERE reverse(s) = '32100k' SETTINGS optimize_idempotent_and_involutive_functions = 0) WHERE explain ILIKE '%Granules: %/%';

-- A constant that is equal to several values of the column, or that the function distinguishes from an equal one: no row may be lost.
CREATE TABLE special
(
    s String, d Decimal(38, 0), f Float64,
    INDEX d_minmax d TYPE minmax GRANULARITY 1,
    INDEX f_bloom f TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
INSERT INTO special VALUES
    ('cba', '1000000000000000000000000000000', 0.), ('\0cba', '1000000000000000000000000000001', -0.), ('\0\0cba', 1, 0.291), ('abc', 2, nan), ('x', 3, 1);

SELECT '-- The results with and without the optimizations';
SELECT * FROM
(
    SELECT 'keys', count() FROM keys WHERE reverse(s) = '32100k'
    UNION ALL SELECT 'keys, !=', count() FROM keys WHERE reverse(s) != '32100k'
    UNION ALL SELECT 'keys, NOT =', count() FROM keys WHERE NOT (reverse(s) = '32100k')
    UNION ALL SELECT 'keys, IN', count() FROM keys WHERE reverse(s) IN ('32100k', '99991k', 'x')
    UNION ALL SELECT 'keys, NOT IN', count() FROM keys WHERE reverse(s) NOT IN ('32100k', '99991k', 'x')
    UNION ALL SELECT 'keys, IN with NULL', count() FROM keys WHERE reverse(s) IN ('32100k', NULL)
    UNION ALL SELECT 'keys, a large set', count() FROM keys WHERE reverse(s) IN (arrayMap(x -> reverse('k' || leftPad(toString(x), 5, '0')), range(1001)))
    UNION ALL SELECT 'keys, <', count() FROM keys WHERE reverse(s) < '2'
    UNION ALL SELECT 'keys, NULL', count() FROM keys WHERE reverse(s) = NULL
    UNION ALL SELECT 'keys, minmax', count() FROM keys WHERE bitXor(n, 7) = 5.
    UNION ALL SELECT 'keys, minmax !=', count() FROM keys WHERE bitXor(h, 3) != 2
    UNION ALL SELECT 'keys, minmax NOT IN', count() FROM keys WHERE bitXor(h, 3) NOT IN (2)
    UNION ALL SELECT 'keys, inexact', count() FROM keys WHERE bitXor(n, 7) = 5.5
    UNION ALL SELECT 'keys, Nullable', count() FROM keys WHERE reverse(ns) = '32100k'
    UNION ALL SELECT 'keys, LowCardinality', count() FROM keys WHERE reverse(ls) IN ('32100k')
    UNION ALL SELECT 'keys, LowCardinality(Nullable)', count() FROM keys WHERE reverse(lns) = '32100k'
    UNION ALL SELECT 'keys, idempotent', count() FROM keys WHERE lower(s) = 'k00123'
    UNION ALL SELECT 'keys, idempotent impossible', count() FROM keys WHERE lower(s) = 'K00123'
    UNION ALL SELECT 'keys, idempotent NOT', count() FROM keys WHERE NOT (lower(s) = 'K00123')
    UNION ALL SELECT 'keys, idempotent OR', count() FROM keys WHERE lower(s) = 'K00123' OR s = 'k00123'
    UNION ALL SELECT 'lower_keys, IN', count() FROM lower_keys WHERE lower(s) IN ('k00123', 'K10123', 'K15123')
    UNION ALL SELECT 'lower_keys, involution', count() FROM lower_keys WHERE reverse(lower(s)) = '32100k'
    UNION ALL SELECT 'lower_keys, view', count() FROM lower_keys_view WHERE lower(l) = 'k00123'
    UNION ALL SELECT 'reverse_keys', count() FROM reverse_keys WHERE reverse(s) = '32100k'
    UNION ALL SELECT 'special, FixedString', count() FROM special WHERE reverse(s) = toFixedString('abc', 5)
    UNION ALL SELECT 'special, FixedString, idempotent', count() FROM special WHERE trimBoth(s, '\0') = toFixedString('abc', 5)
    UNION ALL SELECT 'special, Decimal', count() FROM special WHERE -d = -1e30
    UNION ALL SELECT 'special, zero', count() FROM special WHERE negate(f) = 0.
    UNION ALL SELECT 'special, zero in a set', count() FROM special WHERE negate(f) IN (0., 1.)
    UNION ALL SELECT 'special, NaN', count() FROM special WHERE negate(f) = nan
    UNION ALL SELECT 'special, floor', count() FROM special WHERE floor(f, 2) = 0.29
    UNION ALL SELECT 'special, floor impossible', count() FROM special WHERE floor(f, 2) = 0.291
)
ORDER BY ALL
SETTINGS optimize_idempotent_and_involutive_functions = 1;

SELECT * FROM
(
    SELECT 'keys', count() FROM keys WHERE reverse(s) = '32100k'
    UNION ALL SELECT 'keys, !=', count() FROM keys WHERE reverse(s) != '32100k'
    UNION ALL SELECT 'keys, NOT =', count() FROM keys WHERE NOT (reverse(s) = '32100k')
    UNION ALL SELECT 'keys, IN', count() FROM keys WHERE reverse(s) IN ('32100k', '99991k', 'x')
    UNION ALL SELECT 'keys, NOT IN', count() FROM keys WHERE reverse(s) NOT IN ('32100k', '99991k', 'x')
    UNION ALL SELECT 'keys, IN with NULL', count() FROM keys WHERE reverse(s) IN ('32100k', NULL)
    UNION ALL SELECT 'keys, a large set', count() FROM keys WHERE reverse(s) IN (arrayMap(x -> reverse('k' || leftPad(toString(x), 5, '0')), range(1001)))
    UNION ALL SELECT 'keys, <', count() FROM keys WHERE reverse(s) < '2'
    UNION ALL SELECT 'keys, NULL', count() FROM keys WHERE reverse(s) = NULL
    UNION ALL SELECT 'keys, minmax', count() FROM keys WHERE bitXor(n, 7) = 5.
    UNION ALL SELECT 'keys, minmax !=', count() FROM keys WHERE bitXor(h, 3) != 2
    UNION ALL SELECT 'keys, minmax NOT IN', count() FROM keys WHERE bitXor(h, 3) NOT IN (2)
    UNION ALL SELECT 'keys, inexact', count() FROM keys WHERE bitXor(n, 7) = 5.5
    UNION ALL SELECT 'keys, Nullable', count() FROM keys WHERE reverse(ns) = '32100k'
    UNION ALL SELECT 'keys, LowCardinality', count() FROM keys WHERE reverse(ls) IN ('32100k')
    UNION ALL SELECT 'keys, LowCardinality(Nullable)', count() FROM keys WHERE reverse(lns) = '32100k'
    UNION ALL SELECT 'keys, idempotent', count() FROM keys WHERE lower(s) = 'k00123'
    UNION ALL SELECT 'keys, idempotent impossible', count() FROM keys WHERE lower(s) = 'K00123'
    UNION ALL SELECT 'keys, idempotent NOT', count() FROM keys WHERE NOT (lower(s) = 'K00123')
    UNION ALL SELECT 'keys, idempotent OR', count() FROM keys WHERE lower(s) = 'K00123' OR s = 'k00123'
    UNION ALL SELECT 'lower_keys, IN', count() FROM lower_keys WHERE lower(s) IN ('k00123', 'K10123', 'K15123')
    UNION ALL SELECT 'lower_keys, involution', count() FROM lower_keys WHERE reverse(lower(s)) = '32100k'
    UNION ALL SELECT 'lower_keys, view', count() FROM lower_keys_view WHERE lower(l) = 'k00123'
    UNION ALL SELECT 'reverse_keys', count() FROM reverse_keys WHERE reverse(s) = '32100k'
    UNION ALL SELECT 'special, FixedString', count() FROM special WHERE reverse(s) = toFixedString('abc', 5)
    UNION ALL SELECT 'special, FixedString, idempotent', count() FROM special WHERE trimBoth(s, '\0') = toFixedString('abc', 5)
    UNION ALL SELECT 'special, Decimal', count() FROM special WHERE -d = -1e30
    UNION ALL SELECT 'special, zero', count() FROM special WHERE negate(f) = 0.
    UNION ALL SELECT 'special, zero in a set', count() FROM special WHERE negate(f) IN (0., 1.)
    UNION ALL SELECT 'special, NaN', count() FROM special WHERE negate(f) = nan
    UNION ALL SELECT 'special, floor', count() FROM special WHERE floor(f, 2) = 0.29
    UNION ALL SELECT 'special, floor impossible', count() FROM special WHERE floor(f, 2) = 0.291
)
ORDER BY ALL
SETTINGS optimize_idempotent_and_involutive_functions = 0;

-- A skip index passes its result for a part of a disjunction by the position of this part in the analyzed condition, so the conditions
-- of all indexes must have the same layout. Only the row with x = 9 matches each filter, and only its granule is read.
SET use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, allow_key_condition_coalesce_rewrite = 1;
-- The folding analyzes the condition one more time, so it can hide a difference between the first two passes.
SET use_constant_folding_in_index_analysis = 0;

CREATE TABLE disjunction
(
    id UInt32, p UInt8, s String, ns Nullable(String), k Int64, x UInt32,
    INDEX s_minmax s TYPE minmax GRANULARITY 1,
    INDEX ns_minmax ns TYPE minmax GRANULARITY 1,
    INDEX k_minmax k TYPE minmax GRANULARITY 1,
    INDEX x_minmax x TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO disjunction SELECT number, 1, 'aaa', 'aaa', 1, number FROM numbers(16);

CREATE TABLE disjunction_set
(
    id UInt32, p UInt8, s String, ns Nullable(String), k Int64, x UInt32,
    INDEX s_set s TYPE set(0) GRANULARITY 1,
    INDEX k_set k TYPE set(0) GRANULARITY 1,
    INDEX x_minmax x TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO disjunction_set SELECT * FROM disjunction;

CREATE TABLE disjunction_partitioned AS disjunction ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 4, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO disjunction_partitioned SELECT * FROM disjunction;

CREATE TABLE disjunction_functions AS disjunction;
ALTER TABLE disjunction_functions
    ADD INDEX lower_minmax lower(s) TYPE minmax GRANULARITY 1,
    ADD INDEX reverse_minmax reverse(s) TYPE minmax GRANULARITY 1,
    ADD INDEX reverse_ns_minmax reverse(ns) TYPE minmax GRANULARITY 1;
INSERT INTO disjunction_functions SELECT * FROM disjunction;

SELECT '-- A disjunction with another indexed column';
SELECT * FROM
(
    SELECT '=' AS filter, count() AS rows FROM disjunction WHERE reverse(s) = 'abc' OR x = 9
    UNION ALL SELECT 'IN', count() FROM disjunction WHERE reverse(s) IN ('abc', 'abd') OR x = 9
    UNION ALL SELECT '!=', count() FROM disjunction WHERE reverse(s) != 'aaa' OR x = 9
    UNION ALL SELECT 'NOT (... OR ...)', count() FROM disjunction WHERE NOT (reverse(s) != 'abc' OR s != 'cba') OR x = 9
    UNION ALL SELECT 'two involutions', count() FROM disjunction WHERE reverse(s) = 'abc' OR negate(k) = -5 OR x = 9
    UNION ALL SELECT 'nullIf of an involution', count() FROM disjunction_functions WHERE nullIf(reverse(s), 'x') = 'abc' OR x = 9
    UNION ALL SELECT 'coalesce of an involution', count() FROM disjunction_functions WHERE coalesce(reverse(ns), reverse(s)) = 'abc' OR x = 9
    UNION ALL SELECT 'an impossible constant', count() FROM disjunction WHERE reverse(lower(s)) = 'CBA' OR k = 5 OR x = 9
    UNION ALL SELECT 'nested involutions', count() FROM disjunction WHERE negate(bitNot(k)) = 5 OR x = 9
    UNION ALL SELECT 'set index', count() FROM disjunction_set WHERE reverse(s) = 'abc' OR x = 9
    UNION ALL SELECT 'set index, two involutions', count() FROM disjunction_set WHERE reverse(s) = 'abc' OR negate(k) = -5 OR x = 9
    UNION ALL SELECT 'a part of the set is possible', count() FROM disjunction_functions WHERE reverse(lower(s)) IN ('CBA', 'cba') OR x = 9
    UNION ALL SELECT 'an involution of nullIf', count() FROM disjunction WHERE reverse(nullIf(s, 'x')) = 'abc' OR x = 9
    UNION ALL SELECT 'an involution of ifNull', count() FROM disjunction WHERE reverse(ifNull(ns, lower(s))) = 'CBA' OR x = 9
)
ORDER BY ALL
SETTINGS optimize_idempotent_and_involutive_functions = 1;

SELECT * FROM
(
    SELECT '=' AS filter, count() AS rows FROM disjunction WHERE reverse(s) = 'abc' OR x = 9
    UNION ALL SELECT 'IN', count() FROM disjunction WHERE reverse(s) IN ('abc', 'abd') OR x = 9
    UNION ALL SELECT '!=', count() FROM disjunction WHERE reverse(s) != 'aaa' OR x = 9
    UNION ALL SELECT 'NOT (... OR ...)', count() FROM disjunction WHERE NOT (reverse(s) != 'abc' OR s != 'cba') OR x = 9
    UNION ALL SELECT 'two involutions', count() FROM disjunction WHERE reverse(s) = 'abc' OR negate(k) = -5 OR x = 9
    UNION ALL SELECT 'nullIf of an involution', count() FROM disjunction_functions WHERE nullIf(reverse(s), 'x') = 'abc' OR x = 9
    UNION ALL SELECT 'coalesce of an involution', count() FROM disjunction_functions WHERE coalesce(reverse(ns), reverse(s)) = 'abc' OR x = 9
    UNION ALL SELECT 'an impossible constant', count() FROM disjunction WHERE reverse(lower(s)) = 'CBA' OR k = 5 OR x = 9
    UNION ALL SELECT 'nested involutions', count() FROM disjunction WHERE negate(bitNot(k)) = 5 OR x = 9
    UNION ALL SELECT 'set index', count() FROM disjunction_set WHERE reverse(s) = 'abc' OR x = 9
    UNION ALL SELECT 'set index, two involutions', count() FROM disjunction_set WHERE reverse(s) = 'abc' OR negate(k) = -5 OR x = 9
    UNION ALL SELECT 'a part of the set is possible', count() FROM disjunction_functions WHERE reverse(lower(s)) IN ('CBA', 'cba') OR x = 9
    UNION ALL SELECT 'an involution of nullIf', count() FROM disjunction WHERE reverse(nullIf(s, 'x')) = 'abc' OR x = 9
    UNION ALL SELECT 'an involution of ifNull', count() FROM disjunction WHERE reverse(ifNull(ns, lower(s))) = 'CBA' OR x = 9
)
ORDER BY ALL
SETTINGS optimize_idempotent_and_involutive_functions = 0;

SELECT 'while reading', count() FROM disjunction WHERE reverse(s) = 'abc' OR x = 9 SETTINGS use_skip_indexes_on_data_read = 1;
SELECT 'constant folding', count() FROM disjunction_partitioned WHERE (reverse(s) = 'abc' OR x = 9) AND p = 1 SETTINGS use_constant_folding_in_index_analysis = 1;

SELECT '=', groupArray(extract(explain, '\\d+/\\d+'))[-1] AS granules FROM (EXPLAIN indexes = 1 SELECT * FROM disjunction WHERE reverse(s) = 'abc' OR x = 9) WHERE explain ILIKE '%Granules: %/%';
SELECT 'NOT (... OR ...)', groupArray(extract(explain, '\\d+/\\d+'))[-1] AS granules FROM (EXPLAIN indexes = 1 SELECT * FROM disjunction WHERE NOT (reverse(s) != 'abc' OR s != 'cba') OR x = 9) WHERE explain ILIKE '%Granules: %/%';
SELECT 'two involutions', groupArray(extract(explain, '\\d+/\\d+'))[-1] AS granules FROM (EXPLAIN indexes = 1 SELECT * FROM disjunction WHERE reverse(s) = 'abc' OR negate(k) = -5 OR x = 9) WHERE explain ILIKE '%Granules: %/%';
SELECT 'an involution of nullIf', groupArray(extract(explain, '\\d+/\\d+'))[-1] AS granules FROM (EXPLAIN indexes = 1 SELECT * FROM disjunction WHERE reverse(nullIf(s, 'x')) = 'abc' OR x = 9) WHERE explain ILIKE '%Granules: %/%';

DROP VIEW legacy_least_view;
DROP VIEW lower_keys_view;
DROP VIEW keys_view;
DROP TABLE disjunction_functions;
DROP TABLE disjunction_partitioned;
DROP TABLE disjunction_set;
DROP TABLE disjunction;
DROP TABLE special;
DROP TABLE reverse_keys;
DROP TABLE lower_keys;
DROP TABLE keys;
DROP TABLE ints;
DROP TABLE strings;
