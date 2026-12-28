SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0, max_threads = 1, max_block_size = 7;
SET query_plan_filter_push_down = 0, query_plan_fuse_filter_into_array_join = 0, async_insert = 0;

-- Each block has two runs of three rows. The same position in different blocks holds different keys.
CREATE TABLE pairs (k String, v String) ENGINE = Memory;
INSERT INTO pairs VALUES ('a', 'A'), ('d', 'D'), ('b', 'B'), ('e', 'E'), ('c', 'C'), ('f', 'F');
SELECT k FROM pairs ARRAY JOIN range(3) AS r ORDER BY k SETTINGS compile_sort_description = 0;

-- The inserts squash whole blocks, a block with an unused value, and slices that split a run.
CREATE TABLE sink (k String, v String, r UInt64) ENGINE = Memory;
SET use_strict_insert_block_limits = 0;
INSERT INTO sink SELECT k, v, r FROM pairs ARRAY JOIN range(3) AS r;
INSERT INTO sink SELECT k, v, r FROM pairs ARRAY JOIN range(3) AS r WHERE k != 'e';
INSERT INTO sink SELECT k, v, r FROM pairs ARRAY JOIN range(3) AS r
SETTINGS use_strict_insert_block_limits = 1, max_insert_block_size_rows = 5;
SELECT k, v, arraySort(groupArray(r)) FROM sink GROUP BY k, v ORDER BY k, v;

-- A single replicated row completes the first block after two ordinary rows.
TRUNCATE TABLE sink;
TRUNCATE TABLE pairs;
INSERT INTO pairs VALUES ('a', 'A'), ('b', 'B');
INSERT INTO pairs VALUES ('c', 'C'), ('d', 'D');
INSERT INTO sink SELECT k, v, r FROM pairs ARRAY JOIN range(if(k < 'c', 1, 3)) AS r
SETTINGS use_strict_insert_block_limits = 1, max_insert_block_size_rows = 3;
SELECT k, v, arraySort(groupArray(r)) FROM sink GROUP BY k, v ORDER BY k;

DROP TABLE sink;
DROP TABLE pairs;
