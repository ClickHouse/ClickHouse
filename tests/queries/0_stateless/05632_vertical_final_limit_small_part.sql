-- Disable force_primary_key_reverse_order: the check of `read_rows` relies on the target key '0' being the first one in the sorting key order
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_vf_limit;
CREATE TABLE t_vf_limit (k String, v String, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY k SETTINGS index_granularity = 1024;
SYSTEM STOP MERGES t_vf_limit;
INSERT INTO t_vf_limit SELECT toString(cityHash64(number)), 'x', 1 FROM numbers(25000) SETTINGS min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, max_insert_block_size = 1000000;
INSERT INTO t_vf_limit SELECT toString(cityHash64(number * 10)), 'y', 2 FROM numbers(2500) SETTINGS min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, max_insert_block_size = 1000000;
-- A small part spanning the whole key range holds the newest version of a key and the only row that passes the filter.
INSERT INTO t_vf_limit SELECT if(number = 0, '0', toString(cityHash64(number * 199))), if(number = 0, 'target', 'z'), 3 FROM numbers(100);

SELECT k FROM t_vf_limit FINAL WHERE v = 'target' LIMIT 1
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 1024, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, log_comment = 'vf_limit_small_part';
SYSTEM FLUSH LOGS query_log;
SELECT read_rows < 15000 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'vf_limit_small_part';
-- The plain FINAL merge stops early too, so check that the query runs vertical FINAL.
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT k FROM t_vf_limit FINAL WHERE v = 'target' LIMIT 1
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 1024, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0)
WHERE explain ILIKE '%SelectByIndicesTransform%';

-- The rows selected before a chunk is merged to its end are emitted only once.
SELECT count(), sum(cityHash64(k, v, ver)) FROM t_vf_limit FINAL SETTINGS enable_vertical_final = 0, max_threads = 1;
SELECT count(), sum(cityHash64(k, v, ver)) FROM t_vf_limit FINAL SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64;
SELECT count(), sum(cityHash64(k, v, ver)) FROM t_vf_limit FINAL SETTINGS enable_vertical_final = 1, max_threads = 4, max_block_size = 64;
SELECT v, count() FROM t_vf_limit FINAL GROUP BY v ORDER BY v SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64;
-- Under a LIMIT the merge emits the selections of chunks that waited too long, each row once.
-- A LIMIT below the rows of the table, which the FINAL output never reaches.
SELECT count(), sum(cityHash64(k, v, ver)) FROM (SELECT k, v, ver FROM t_vf_limit FINAL LIMIT 27599) SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64;
SELECT count(), sum(cityHash64(k, v, ver)) FROM (SELECT k, v, ver FROM t_vf_limit FINAL LIMIT 27599) SETTINGS enable_vertical_final = 1, max_threads = 4, max_block_size = 64;
SELECT v, count() FROM (SELECT v FROM t_vf_limit FINAL LIMIT 27599) GROUP BY v ORDER BY v SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64;
DROP TABLE t_vf_limit;

-- A one-row part: its only row is selected and its input ends at once, while the other inputs are still merged.
DROP TABLE IF EXISTS t_vf_last;
CREATE TABLE t_vf_last (k UInt64, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY k SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_vf_last;
INSERT INTO t_vf_last SELECT number * 2, 1 FROM numbers(2500);
INSERT INTO t_vf_last SELECT number * 2 + 1, 1 FROM numbers(2500);
INSERT INTO t_vf_last VALUES (0, 2);
SELECT count(), sum(k), sum(ver) FROM t_vf_last FINAL SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000;
SELECT count(), sum(k), sum(ver) FROM (SELECT k, ver FROM t_vf_last FINAL LIMIT 5000) SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000;
DROP TABLE t_vf_last;

-- Without a LIMIT that can stop the read, every chunk's selection leaves the merge in one block, so a full scan keeps its blocks.
DROP TABLE IF EXISTS t_vf_blocks;
CREATE TABLE t_vf_blocks (k String, v String, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY k SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_vf_blocks;
INSERT INTO t_vf_blocks SELECT toString(number), 'x', 1 FROM numbers(1000);
INSERT INTO t_vf_blocks SELECT toString(number), 'y', 2 FROM numbers(10);
SELECT uniqExactIf(bn, v = 'y') FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
SELECT uniqExact(bn) FROM (SELECT blockNumber() AS bn FROM t_vf_blocks FINAL)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
SELECT uniqExactIf(bn, v = 'y') FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL WHERE k != '')
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0, optimize_move_to_prewhere = 0, optimize_move_to_prewhere_if_final = 0;
-- `bn` is a sort key, so it is computed below the sort.
SELECT uniqExactIf(bn, v = 'y') FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL ORDER BY v, bn LIMIT 1009)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
SELECT uniqExactIf(bn, v = 'y') FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL LIMIT 1009)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0, exact_rows_before_limit = 1;
SELECT uniqExactIf(bn, v = 'y') FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL LIMIT 18446744073709551615 OFFSET 1)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
-- A LIMIT equal to the rows of the read cannot stop it early.
SELECT uniqExactIf(bn, v = 'y') FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL LIMIT 1010)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
-- Under a LIMIT the small part's selection leaves the merge in several blocks, and the growing wait bounds their number.
SELECT uniqExactIf(bn, v = 'y') > 1 FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL LIMIT 1009)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
SELECT uniqExactIf(bn, v = 'y') > 1 FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL WHERE k != '' LIMIT 1009)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0, optimize_move_to_prewhere = 0, optimize_move_to_prewhere_if_final = 0;
SELECT uniqExactIf(bn, v = 'y') <= 4 FROM (SELECT blockNumber() AS bn, v FROM t_vf_blocks FINAL LIMIT 1009)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 64, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0;
DROP TABLE t_vf_blocks;

-- Many small parts and one part whose first rows are the only matches: the matches are emitted after `max_block_size` selected rows.
DROP TABLE IF EXISTS t_vf_many;
CREATE TABLE t_vf_many (k UInt64, m UInt8, s String, p UInt8, ver UInt64) ENGINE = ReplacingMergeTree(ver) PARTITION BY p ORDER BY k
SETTINGS index_granularity = 64, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_vf_many;
INSERT INTO t_vf_many SELECT 1000 + number, 0, '', number % 30, 1 FROM numbers(122880) SETTINGS max_partitions_per_insert_block = 0, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, max_insert_block_size = 1000000;
INSERT INTO t_vf_many SELECT if(number < 32, number, 1000 + (number - 32) * 125), number < 32, repeat('x', 100), 99, 2 FROM numbers(1024);
SELECT k FROM t_vf_many FINAL WHERE m = 1 LIMIT 1
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 1024, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0, log_comment = 'vf_limit_many_parts';
-- `s` is read lazily, so the main read is narrower and its chunks are longer.
SELECT k, s FROM t_vf_many FINAL WHERE m = 1 LIMIT 1
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 1024, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 1, log_comment = 'vf_limit_many_parts_lazy';
-- The correlated subquery reads a copy of its input's plan, made after the LIMIT reached the read. Both reads count.
SELECT k, (SELECT max(number) FROM numbers(10) WHERE number < k) FROM (SELECT k FROM t_vf_many FINAL WHERE m = 1 LIMIT 1)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 1024, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 0, correlated_subqueries_use_in_memory_buffer = 0, log_comment = 'vf_limit_many_parts_copy';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows < if(log_comment = 'vf_limit_many_parts_copy', 155000, 100000) FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('vf_limit_many_parts', 'vf_limit_many_parts_lazy', 'vf_limit_many_parts_copy')
ORDER BY log_comment;
SELECT count() FROM (EXPLAIN SELECT k, s FROM t_vf_many FINAL WHERE m = 1 LIMIT 1
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 1024, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0, query_plan_optimize_lazy_materialization = 1)
WHERE explain ILIKE '%JoinLazyColumns%';
SELECT count(), sum(cityHash64(k, m, s, ver)) FROM (SELECT * FROM t_vf_many FINAL LIMIT 123903)
SETTINGS enable_vertical_final = 0, max_threads = 1, max_block_size = 1024, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0;
SELECT count(), sum(cityHash64(k, m, s, ver)) FROM (SELECT * FROM t_vf_many FINAL LIMIT 123903)
SETTINGS enable_vertical_final = 1, max_threads = 1, max_block_size = 1024, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0;
SELECT count(), sum(cityHash64(k, m, s, ver)) FROM (SELECT * FROM t_vf_many FINAL LIMIT 123903)
SETTINGS enable_vertical_final = 1, max_threads = 4, max_block_size = 1024, preferred_block_size_bytes = 1000000, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0;
DROP TABLE t_vf_many;
