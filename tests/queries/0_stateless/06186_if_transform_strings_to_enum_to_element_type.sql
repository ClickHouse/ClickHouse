-- https://github.com/ClickHouse/ClickHouse/issues/140607
-- `optimize_if_transform_strings_to_enum` must not change the result of `transform` for any element type of the `to` array.

DROP TABLE IF EXISTS t_tf;
DROP TABLE IF EXISTS t_tf_dst;

CREATE TABLE t_tf (k UInt8) ENGINE = Memory;
INSERT INTO t_tf VALUES (1), (2), (3);

-- The reproducer from the issue: SELECT and INSERT ... SELECT, setting 1 and 0.
SELECT k, hex(transform(k, [1, 2], [toFixedString('a', 2), toFixedString('b', 2)], 'z')) AS h FROM t_tf ORDER BY k SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT k, hex(transform(k, [1, 2], [toFixedString('a', 2), toFixedString('b', 2)], 'z')) AS h FROM t_tf ORDER BY k SETTINGS optimize_if_transform_strings_to_enum = 0;

CREATE TABLE t_tf_dst (k UInt8, v String) ENGINE = Memory;
INSERT INTO t_tf_dst SELECT k, transform(k, [1, 2], [toFixedString('a', 2), toFixedString('b', 2)], 'z') FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
INSERT INTO t_tf_dst SELECT k + 10, transform(k, [1, 2], [toFixedString('a', 2), toFixedString('b', 2)], 'z') FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;
SELECT k, hex(v) FROM t_tf_dst ORDER BY k;

-- Every element type of the `to` array, setting 1 and 0 (`groupArray` over a `Nullable` argument).
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toFixedString('a', 2), toFixedString('b', 2)], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toFixedString('a', 2), toFixedString('b', 2)], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toNullable('a'), 'b'], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toNullable('a'), 'b'], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toNullable(toFixedString('a', 2)), toFixedString('b', 2)], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toNullable(toFixedString('a', 2)), toFixedString('b', 2)], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality('a'), toLowCardinality('b')], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality('a'), toLowCardinality('b')], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality(toFixedString('a', 2)), toLowCardinality(toFixedString('b', 2))], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality(toFixedString('a', 2)), toLowCardinality(toFixedString('b', 2))], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality(toNullable('a')), toLowCardinality(toNullable('b'))], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality(toNullable('a')), toLowCardinality(toNullable('b'))], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality(toNullable(toFixedString('a', 2))), toLowCardinality(toNullable(toFixedString('b', 2)))], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 1;
SELECT arraySort(groupArray(hex(transform(k, [1, 2], [toLowCardinality(toNullable(toFixedString('a', 2))), toLowCardinality(toNullable(toFixedString('b', 2)))], 'z')))) FROM t_tf SETTINGS optimize_if_transform_strings_to_enum = 0;

-- The rewrite still applies to `String` elements, and not to `LowCardinality(String)` or `FixedString`.
SET optimize_if_transform_strings_to_enum = 1;
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT transform(k, [1, 2], ['a', 'b'], 'z') FROM t_tf) WHERE explain ILIKE '%Enum8%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT transform(k, [1, 2], [toLowCardinality('a'), toLowCardinality('b')], 'z') FROM t_tf) WHERE explain ILIKE '%Enum8%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT transform(k, [1, 2], [toFixedString('a', 2), toFixedString('b', 2)], 'z') FROM t_tf) WHERE explain ILIKE '%Enum8%';

-- 65536 distinct values (with the default) fit an `Enum16`; 65537 do not, so the rewrite is skipped.
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT transform(k, range(65535), CAST(range(65535), 'Array(String)'), 'z') FROM t_tf) WHERE explain ILIKE '%Enum16%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT transform(k, range(65536), CAST(range(65536), 'Array(String)'), 'z') FROM t_tf) WHERE explain ILIKE '%Enum16%';
SELECT sum(cityHash64(transform(number, range(65535), CAST(range(65535), 'Array(String)'), 'z'))) = sum(cityHash64(if(number < 65535, toString(number), 'z'))) FROM numbers(65538);
SELECT sum(cityHash64(transform(number, range(65536), CAST(range(65536), 'Array(String)'), 'z'))) = sum(cityHash64(if(number < 65536, toString(number), 'z'))) FROM numbers(65538);

-- A GROUP BY key and its group_by_use_nulls clone are rewritten consistently.
SELECT transform(number % 3, [1, 2], ['a', 'b'], 'z') AS v, count() FROM numbers(4) GROUP BY v WITH CUBE ORDER BY v SETTINGS group_by_use_nulls = 1;

DROP TABLE t_tf;
DROP TABLE t_tf_dst;
