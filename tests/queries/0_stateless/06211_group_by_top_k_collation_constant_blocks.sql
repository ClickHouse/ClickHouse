-- Tags: no-fasttest
-- `COLLATE` requires ICU.
SET max_threads = 1, max_rows_to_group_by = 0, enable_group_by_top_k_optimization = 1;
SET group_by_top_k_optimization_observation_rows = 0, query_plan_max_limit_for_top_k_optimization = 1000;

CREATE TEMPORARY TABLE pairs (a String, b String) ENGINE = Memory;

-- Each insert supplies a block with a single group. Fill the heap, trim it,
-- reject a worse group and count more occurrences of a retained group.
INSERT INTO pairs SELECT 'd', 'x' FROM numbers(31);
INSERT INTO pairs SELECT 'c', 'x' FROM numbers(17);
INSERT INTO pairs SELECT 'b', 'x' FROM numbers(7);
INSERT INTO pairs SELECT 'a', 'x' FROM numbers(29);
INSERT INTO pairs SELECT 'z', 'x' FROM numbers(51);
INSERT INTO pairs SELECT 'b', 'x' FROM numbers(11);
SELECT a, b, count() FROM pairs GROUP BY a, b ORDER BY a COLLATE 'en', b LIMIT 2;

-- The first key is constant, but the second key changes inside the block.
INSERT INTO pairs SELECT 'a', if(number = 37, 'a', 'x') FROM numbers(100);
SELECT a, b, count() FROM pairs GROUP BY a, b ORDER BY a COLLATE 'en', b LIMIT 2;

-- Canonically equivalent strings sort together but remain distinct grouping keys.
INSERT INTO pairs SELECT if(number % 2, 'é', concat('e', unhex('CC81'))), 'x' FROM numbers(60);
SELECT hex(a), b, n FROM
(
    SELECT a, b, count() AS n FROM pairs GROUP BY a, b ORDER BY a DESC COLLATE 'en', b LIMIT 3
)
ORDER BY hex(a);
