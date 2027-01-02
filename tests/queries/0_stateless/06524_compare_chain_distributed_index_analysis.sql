-- the replicas of distributed index analysis get the bounds of comparison chains from the initiator

SET allow_experimental_parallel_reading_from_replicas = 0;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_two_replicas';
SET max_parallel_replicas = 2;
SET distributed_index_analysis = 1, distributed_index_analysis_for_non_shared_merge_tree = 1;
SET optimize_and_compare_chain = 1;
-- ignore `Cannot connect to {}. It will not participate in distributed index analysis`
SET send_logs_level = 'error';

DROP TABLE IF EXISTS t_chain_dia;
DROP TABLE IF EXISTS t_chain_dia_final;

-- one part per row, so the replicas analyze a share of the parts
CREATE TABLE t_chain_dia (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS distributed_index_analysis_min_parts_to_activate = 1, distributed_index_analysis_min_indexes_bytes_to_activate = 0;
SYSTEM STOP MERGES t_chain_dia;
INSERT INTO t_chain_dia SELECT number, number + 1 FROM numbers(20) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_threads = 1, async_insert = 0;

-- the statistics of b would prune the parts before the primary key
SET use_statistics_for_part_pruning = 0;

SELECT count() FROM t_chain_dia PREWHERE a < b WHERE b < 5;
-- 5 parts have a < 5, the replicas get no other condition
SELECT extract(explain, 'Granules: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_dia PREWHERE a < b WHERE b < 5) WHERE explain LIKE '%Granules: %/%';
SELECT 'distributed', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_dia PREWHERE a < b WHERE b < 5) WHERE explain LIKE '%Distributed:%';

-- with FINAL the filters before and after the merge see different values of b
CREATE TABLE t_chain_dia_final (a UInt64, b UInt64, INDEX ib b TYPE bloom_filter GRANULARITY 1) ENGINE = SummingMergeTree ORDER BY a
SETTINGS index_granularity = 1, distributed_index_analysis_min_parts_to_activate = 1, distributed_index_analysis_min_indexes_bytes_to_activate = 0;
SYSTEM STOP MERGES t_chain_dia_final;
INSERT INTO t_chain_dia_final SELECT 1, 1 FROM numbers(20) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_threads = 1, async_insert = 0;

-- without its skip indexes a read with FINAL is analyzed locally
SET apply_prewhere_after_final = 0, use_skip_indexes = 1, use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 0;
SELECT 'final', count() FROM t_chain_dia_final FINAL PREWHERE a >= b WHERE b > 1 AND b IN (1, 20);
SELECT 'final, distributed', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_dia_final FINAL PREWHERE a >= b WHERE b > 1 AND b IN (1, 20)) WHERE explain LIKE '%Distributed:%';

DROP TABLE t_chain_dia;
DROP TABLE t_chain_dia_final;
