-- The three copies of key 8 span rows 9 to 11. The first block keeps the repeated key
-- replicated and the next block has no duplicates, so `MergeSorter` unwraps it.
SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0, query_plan_top_k_through_array_join = 0;
SET max_threads = 1, max_block_size = 10, compile_sort_description = 0, prefer_external_sort_block_bytes = 0;
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;

DROP TABLE IF EXISTS ties;
CREATE TABLE ties (s String, tag String, arr Array(UInt8)) ENGINE = Memory;

-- Interleave small and large keys to give each input block repeated values over 1 KiB.
INSERT INTO ties SELECT concat(leftPad(toString(k), 2, '0'), repeat('x', 1100)), toString(k % 3), range(if(k >= 50, 2, if(k = 8, 3, 1)))
FROM (SELECT intDiv(number, 2) + 50 * (number % 2) AS k FROM numbers(100));

-- The first two limits end at row 9. The last 142 of 152 rows start at row 11.
SELECT count() FROM (SELECT s FROM ties ARRAY JOIN arr ORDER BY s LIMIT 9 WITH TIES);
SELECT count() FROM (SELECT s FROM ties ARRAY JOIN arr ORDER BY s LIMIT 0.059 WITH TIES);
SELECT count() FROM (SELECT s FROM ties ARRAY JOIN arr ORDER BY s LIMIT -142 WITH TIES);

-- Ordered `DISTINCT` compares the saved key across the same boundary and hashes the other key.
SELECT count() FROM (SELECT DISTINCT s, tag FROM (SELECT s, tag FROM ties ARRAY JOIN arr ORDER BY s))
SETTINGS optimize_distinct_in_order = 1, query_plan_remove_redundant_sorting = 0;

DROP TABLE ties;
