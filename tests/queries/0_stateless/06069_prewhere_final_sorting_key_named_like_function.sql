-- A sorting key column named like a non-deterministic call must not let that call pass as the column,
-- otherwise the condition is moved to PREWHERE under FINAL and a stale row can win the merge
SET explain_query_plan_default = 'legacy';
SET optimize_move_to_prewhere = 1;
SET optimize_move_to_prewhere_if_final = 1;
SET apply_prewhere_after_final = 0;
SET max_block_size = 65536, preferred_block_size_bytes = 1000000;

DROP TABLE IF EXISTS t_prewhere_final_block_size_name;

CREATE TABLE t_prewhere_final_block_size_name (k UInt64, `blockSize()` UInt64, data String, v UInt64)
ENGINE = ReplacingMergeTree(v) ORDER BY (k, `blockSize()`)
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_prewhere_final_block_size_name;

-- the old version of k = 5 is read in a block of 1 row, the new one in a block of 10 rows
INSERT INTO t_prewhere_final_block_size_name VALUES (5, 0, 'old', 1);
INSERT INTO t_prewhere_final_block_size_name SELECT number, 0, if(number = 5, 'new', 'other'), 2 FROM numbers(10);

SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_block_size_name FINAL WHERE blockSize() + k = 6) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_block_size_name FINAL WHERE blockSize() + k = 6 SETTINGS allow_reorder_prewhere_conditions = 0) WHERE explain LIKE '%Prewhere filter%';
SELECT countIf(data = 'old') FROM t_prewhere_final_block_size_name FINAL WHERE blockSize() + k = 6;

DROP TABLE t_prewhere_final_block_size_name;
