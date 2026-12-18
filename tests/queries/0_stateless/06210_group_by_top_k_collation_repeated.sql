-- Tags: no-fasttest
-- `COLLATE` requires ICU.
SET max_threads = 1;
SET max_block_size = 1024;
SET max_rows_to_group_by = 0;
SET enable_group_by_top_k_optimization = 1;
SET group_by_top_k_optimization_observation_rows = 0;
SET query_plan_max_limit_for_top_k_optimization = 1000;

-- A common Cyrillic prefix, a different Cyrillic letter, a shorter key and numeric collation.
CREATE TEMPORARY TABLE repeated_strings (s String) ENGINE = Memory;
INSERT INTO repeated_strings
SELECT concat(if(number % 64 = 0, 'б', 'д'), toString(number % 64)) FROM numbers(16384);
SELECT s, count() FROM repeated_strings GROUP BY s ORDER BY s COLLATE 'ru' LIMIT 5;
SELECT s, count() FROM repeated_strings GROUP BY s ORDER BY s DESC COLLATE 'ru' LIMIT 3;
SELECT s, count() FROM repeated_strings GROUP BY s ORDER BY s COLLATE 'ru-u-kn-true' LIMIT 5;

-- The common prefix is longer than a machine word. A different prefix must still be compared in full.
SELECT s, count() FROM
(
    SELECT concat(if(number % 64 = 0, 'привез', 'привет'), toString(number % 64)) AS s FROM numbers(16384)
)
GROUP BY s ORDER BY s COLLATE 'ru' LIMIT 3;

-- The leading key alone decides the repeated blocks. Where it ties, the second key can still win.
CREATE TEMPORARY TABLE repeated_pairs (a String, b String) ENGINE = Memory;
INSERT INTO repeated_pairs SELECT concat('д', leftPad(toString(1024 - number), 4, '0')), 'x' FROM numbers(1024);
INSERT INTO repeated_pairs SELECT 'д0001', 'x' FROM numbers(8192);
INSERT INTO repeated_pairs SELECT 'д9999', 'x' FROM numbers(1024);
INSERT INTO repeated_pairs SELECT 'д0003', if(number % 2 = 0, 'z', 'a') FROM numbers(1024);
SELECT a, b, count() FROM repeated_pairs GROUP BY a, b ORDER BY a COLLATE 'ru', b LIMIT 3;
INSERT INTO repeated_pairs SELECT 'д0000', toString(number % 2) FROM numbers(1024);
SELECT a, b, count() FROM repeated_pairs GROUP BY a, b ORDER BY a COLLATE 'ru', b LIMIT 3;
