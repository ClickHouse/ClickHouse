-- Tags: no-fasttest
-- no-fasttest: `COLLATE` needs ICU.
-- Repeat the same keys across blocks so that falsely rejecting a retained key changes its count.
-- Case differs before the decisive digit. Some keys end inside the eight-byte prefix, others agree past it.
SET max_threads = 1;
SET max_block_size = 1024;
SET group_by_top_k_optimization_observation_rows = 0;
SET enable_group_by_top_k_optimization = 1;
SET query_plan_max_limit_for_top_k_optimization = 1000;

CREATE TEMPORARY TABLE t_prefix (s String) ENGINE = Memory;
INSERT INTO t_prefix
SELECT ['Key00010', 'kEY0002', 'KEY00002', 'key00003', 'key', 'Key00001z', 'KEY00001a', 'keY00001b',
        'key00001', 'Key00002a', 'key00021', 'key00022', 'KEY00020', 'key1', 'Key2', 'Kéy10'][number % 16 + 1]
FROM numbers(32768);

SELECT s, count() FROM t_prefix GROUP BY s ORDER BY s ASC COLLATE 'en' LIMIT 7;
SELECT s, count() FROM t_prefix GROUP BY s ORDER BY s DESC COLLATE 'en' LIMIT 7;
-- Numeric collation must compare digit runs as a whole.
SELECT s, count() FROM t_prefix GROUP BY s ORDER BY s DESC COLLATE 'en-u-kn-true', hex(s) LIMIT 7;

-- The same keys in `Nullable(String)` and `LowCardinality` columns, with NULLs and an empty string.
-- A NULL row must not be decided as the empty string nested under it.
CREATE TEMPORARY TABLE t_prefix_types (n Nullable(String), lc LowCardinality(String), lcn LowCardinality(Nullable(String))) ENGINE = Memory;
INSERT INTO t_prefix_types
SELECT x, ifNull(x, 'NULL'), x
FROM (SELECT if(number % 7 = 3, NULL, ['', 'Key00010', 'kEY0002', 'KEY00002', 'key00003', 'key', 'Key00001z', 'KEY00001a', 'keY00001b',
        'key00001', 'Key00002a', 'key00021', 'key00022', 'KEY00020', 'key1', 'Kéy10'][number % 16 + 1]) AS x FROM numbers(32768));

SELECT n, count() FROM t_prefix_types GROUP BY n ORDER BY n ASC NULLS LAST COLLATE 'en' LIMIT 5;
SELECT n, count() FROM t_prefix_types GROUP BY n ORDER BY n DESC NULLS LAST COLLATE 'en' LIMIT 5;
SELECT n, count() FROM t_prefix_types GROUP BY n ORDER BY n ASC NULLS FIRST COLLATE 'en' LIMIT 5;
SELECT n, count() FROM t_prefix_types GROUP BY n ORDER BY n DESC NULLS FIRST COLLATE 'en' LIMIT 5;
SELECT lc, count() FROM t_prefix_types GROUP BY lc ORDER BY lc ASC COLLATE 'en' LIMIT 5;
SELECT lc, count() FROM t_prefix_types GROUP BY lc ORDER BY lc DESC COLLATE 'en' LIMIT 5;
SELECT lcn, count() FROM t_prefix_types GROUP BY lcn ORDER BY lcn ASC NULLS LAST COLLATE 'en' LIMIT 5;
SELECT lcn, count() FROM t_prefix_types GROUP BY lcn ORDER BY lcn DESC NULLS FIRST COLLATE 'en' LIMIT 5;
SELECT lcn, count() FROM t_prefix_types GROUP BY lcn ORDER BY lcn DESC NULLS LAST COLLATE 'en' LIMIT 5;

-- Unique keys in shuffled order: each `LowCardinality` dictionary is larger than its block.
SELECT s, count() FROM (SELECT toLowCardinality(leftPad(toString(number * 7919 % 5000), 6, '0')) AS s FROM numbers(5000))
GROUP BY s ORDER BY s DESC COLLATE 'en' LIMIT 3;
SELECT s, count() FROM (SELECT toLowCardinality(if(number % 10 = 0, NULL, leftPad(toString(number * 7919 % 5000), 6, '0'))) AS s FROM numbers(5000))
GROUP BY s ORDER BY s DESC NULLS FIRST COLLATE 'en' LIMIT 3;
SELECT s, count() FROM (SELECT toLowCardinality(if(number % 10 = 0, NULL, leftPad(toString(number * 7919 % 5000), 6, '0'))) AS s FROM numbers(5000))
GROUP BY s ORDER BY s ASC NULLS LAST COLLATE 'en' LIMIT 3;

-- Cyrillic keys have no primary ranks, so `Collator::compare` decides them.
SELECT s, count() FROM (SELECT toLowCardinality(concat('д', toString(number % 100))) AS s FROM numbers(32768)) GROUP BY s ORDER BY s ASC COLLATE 'ru' LIMIT 3;
SELECT s, count() FROM (SELECT toNullable(concat('д', toString(number % 100))) AS s FROM numbers(32768)) GROUP BY s ORDER BY s DESC COLLATE 'ru' LIMIT 3;

-- The blocks of a wide part share its dictionary. Both parts have 101 entries, and the best key of the second one has
-- the dictionary position of the worst key of the first one.
DROP TABLE IF EXISTS t_prefix_parts;
CREATE TABLE t_prefix_parts (lc LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_prefix_parts;
INSERT INTO t_prefix_parts SELECT concat('д', toString(100 + number % 100)) FROM numbers(20000);
INSERT INTO t_prefix_parts SELECT concat('б', toString(199 - number % 100)) FROM numbers(20000);
SELECT lc, count() FROM t_prefix_parts GROUP BY lc ORDER BY lc ASC COLLATE 'ru' LIMIT 3;
SELECT lc, count() FROM t_prefix_parts GROUP BY lc ORDER BY lc DESC COLLATE 'ru' LIMIT 3;
DROP TABLE t_prefix_parts;
-- Without a shared dictionary, each block has its own: the same positions, other keys.
SELECT s, count() FROM (SELECT toLowCardinality(if(intDiv(number, 1024) % 2 = 0, concat('д', toString(100 + number % 100)), concat('б', toString(199 - number % 100)))) AS s FROM numbers(4096))
GROUP BY s ORDER BY s ASC COLLATE 'ru' LIMIT 3;
