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
