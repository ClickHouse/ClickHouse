-- Tags: no-openssl-fips
-- `MD5` is not available in the OpenSSL FIPS mode.

-- `IN` casts a `String` key into the `FixedString(N)` type of a subquery set, padding a shorter value with zero bytes
-- and refusing a longer one. An element that does not end in a zero byte is matched by exactly its own bytes, so such
-- a set keeps the primary key (#138469). An element that ends in a zero byte is matched by several key values, so a
-- set holding one keeps the full scan. Each result is followed by the same query with `use_primary_key = 0`.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_str;
DROP TABLE IF EXISTS t_lc;
DROP TABLE IF EXISTS t_null;
DROP TABLE IF EXISTS t_pair;
DROP TABLE IF EXISTS t_hex;
DROP TABLE IF EXISTS t_hex_set;

CREATE TABLE t_str (s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
INSERT INTO t_str VALUES ('a\0c'), ('a\0cd'), ('aa'), ('ab'), ('ab\0'), ('ab\0\0'), ('ab\0\0\0'), ('abcd'), ('abcd\0'), ('ac'), ('b'), ('c');

CREATE TABLE t_lc (s LowCardinality(String)) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
INSERT INTO t_lc SELECT s FROM t_str;

CREATE TABLE t_null (s Nullable(String)) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_null SELECT if(s = 'c', NULL, s) FROM t_str;

CREATE TABLE t_pair (s String, k UInt8) ENGINE = MergeTree ORDER BY (s, k) SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_pair SELECT s, k FROM t_str, (SELECT arrayJoin([1, 2]) AS k);

SELECT 'an element without a trailing zero byte';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString('abcd', 4));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString('abcd', 4)) SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT toFixedString('abcd', 4)))
    WHERE explain LIKE '%Granules: %/%';

SELECT 'elements shorter than the key values around them';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString(x, 2) FROM values('x String', 'aa', 'ac'));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString(x, 2) FROM values('x String', 'aa', 'ac'))
    SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT toFixedString(x, 2) FROM values('x String', 'aa', 'ac')))
    WHERE explain LIKE '%Granules: %/%';

SELECT 'a zero byte inside the element';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString('a\0cd', 4));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString('a\0cd', 4)) SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT toFixedString('a\0cd', 4)))
    WHERE explain LIKE '%Granules: %/%';

SELECT 'NOT IN';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s NOT IN (SELECT toFixedString('abcd', 4));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s NOT IN (SELECT toFixedString('abcd', 4)) SETTINGS use_primary_key = 0;

SELECT 'an element with a trailing zero byte keeps the full scan';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString('ab', 4));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString('ab', 4)) SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT toFixedString('ab', 4)))
    WHERE explain LIKE '%Granules: %/%';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s NOT IN (SELECT toFixedString('ab', 4));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s NOT IN (SELECT toFixedString('ab', 4)) SETTINGS use_primary_key = 0;

SELECT 'a set mixing both kinds keeps the full scan';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString(x, 4) FROM values('x String', 'ab', 'abcd'));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toFixedString(x, 4) FROM values('x String', 'ab', 'abcd'))
    SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT toFixedString(x, 4) FROM values('x String', 'ab', 'abcd')))
    WHERE explain LIKE '%Granules: %/%';

SELECT 'Nullable and LowCardinality elements';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT CAST(x, 'Nullable(FixedString(4))') FROM values('x Nullable(String)', NULL, 'abcd'));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT CAST(x, 'Nullable(FixedString(4))') FROM values('x Nullable(String)', NULL, 'abcd'))
    SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT CAST(x, 'Nullable(FixedString(4))') FROM values('x Nullable(String)', NULL, 'abcd')))
    WHERE explain LIKE '%Granules: %/%';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toLowCardinality(toFixedString('abcd', 4)));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT toLowCardinality(toFixedString('abcd', 4))) SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT toLowCardinality(toFixedString('abcd', 4))))
    WHERE explain LIKE '%Granules: %/%';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT CAST(x, 'LowCardinality(Nullable(FixedString(4)))') FROM values('x Nullable(String)', NULL, 'abcd'));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT CAST(x, 'LowCardinality(Nullable(FixedString(4)))') FROM values('x Nullable(String)', NULL, 'abcd'))
    SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_str WHERE s IN (SELECT CAST(x, 'LowCardinality(Nullable(FixedString(4)))') FROM values('x Nullable(String)', NULL, 'abcd')))
    WHERE explain LIKE '%Granules: %/%';
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT CAST(x, 'LowCardinality(Nullable(FixedString(4)))') FROM values('x Nullable(String)', NULL, 'ab'));
SELECT arraySort(groupArray(s)) FROM t_str WHERE s IN (SELECT CAST(x, 'LowCardinality(Nullable(FixedString(4)))') FROM values('x Nullable(String)', NULL, 'ab'))
    SETTINGS use_primary_key = 0;

SELECT 'LowCardinality(String) key';
SELECT arraySort(groupArray(s)) FROM t_lc WHERE s IN (SELECT toFixedString('abcd', 4));
SELECT arraySort(groupArray(s)) FROM t_lc WHERE s IN (SELECT toFixedString('abcd', 4)) SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_lc WHERE s IN (SELECT toFixedString('abcd', 4)))
    WHERE explain LIKE '%Granules: %/%';

SELECT 'Nullable(String) key';
SELECT count(), countIf(s IS NULL) FROM t_null WHERE s IN (SELECT CAST(x, 'Nullable(FixedString(4))') FROM values('x Nullable(String)', NULL, 'abcd'))
    SETTINGS transform_null_in = 1;
SELECT count(), countIf(s IS NULL) FROM t_null WHERE s IN (SELECT CAST(x, 'Nullable(FixedString(4))') FROM values('x Nullable(String)', NULL, 'abcd'))
    SETTINGS transform_null_in = 1, use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_null WHERE s IN (SELECT toFixedString('abcd', 4)))
    WHERE explain LIKE '%Granules: %/%';

SELECT 'a tuple over a composite key';
SELECT arraySort(groupArray((s, k))) FROM t_pair WHERE (s, k) IN (SELECT toFixedString('abcd', 4), toUInt8(1));
SELECT arraySort(groupArray((s, k))) FROM t_pair WHERE (s, k) IN (SELECT toFixedString('abcd', 4), toUInt8(1)) SETTINGS use_primary_key = 0;
SELECT extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT s FROM t_pair WHERE (s, k) IN (SELECT toFixedString('abcd', 4), toUInt8(1)))
    WHERE explain LIKE '%Granules: %/%';
SELECT arraySort(groupArray((s, k))) FROM t_pair WHERE (s, k) IN (SELECT toFixedString('ab', 4), toUInt8(1));
SELECT arraySort(groupArray((s, k))) FROM t_pair WHERE (s, k) IN (SELECT toFixedString('ab', 4), toUInt8(1)) SETTINGS use_primary_key = 0;

SELECT 'the shape of the report';
CREATE TABLE t_hex (c1 String) ENGINE = MergeTree ORDER BY c1 SETTINGS index_granularity = 128;
INSERT INTO t_hex SELECT concat(hex(MD5(toString(number))), hex(MD5(toString(number + 7)))) FROM numbers(10000);
CREATE TABLE t_hex_set (c1 FixedString(64)) ENGINE = MergeTree ORDER BY c1;
INSERT INTO t_hex_set SELECT toFixedString(c1, 64) FROM t_hex ORDER BY c1 LIMIT 5;
SELECT count() FROM t_hex WHERE c1 IN (SELECT c1 FROM t_hex_set);
SELECT count() FROM t_hex WHERE c1 IN (SELECT c1 FROM t_hex_set) SETTINGS use_primary_key = 0;
SELECT toUInt64(extract(explain, 'Granules: (\\d+)/')) * 10 < toUInt64(extract(explain, '/(\\d+)'))
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_hex WHERE c1 IN (SELECT c1 FROM t_hex_set))
    WHERE explain LIKE '%Granules: %/%';

DROP TABLE t_str;
DROP TABLE t_lc;
DROP TABLE t_null;
DROP TABLE t_pair;
DROP TABLE t_hex;
DROP TABLE t_hex_set;
