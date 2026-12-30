-- Tags: no-azure-blob-storage

CREATE TABLE nation(n_nationkey Int32, n_name String) ENGINE MergeTree ORDER BY n_nationkey;
CREATE TABLE customer(c_custkey Int32, c_nationkey Int32, c_nationkey_copy Int32) ENGINE MergeTree ORDER BY c_custkey SETTINGS index_granularity=10;

SYSTEM STOP MERGES customer;

INSERT INTO nation VALUES (5,'ETHIOPIA'),(6,'FRANCE'),(7,'GERMANY'),(100,'UNKNOWN');

INSERT INTO customer SELECT number, 5, 5 FROM numbers(1000);
INSERT INTO customer SELECT number, 6, 6 FROM numbers(1000);
INSERT INTO customer SELECT number, 7, 7 FROM numbers(1000);
INSERT INTO customer SELECT number, 100, 100 FROM numbers(10);

set use_statistics=1;
SET enable_join_runtime_filters=1;
SET enable_parallel_replicas=0;
SET join_algorithm = 'hash,parallel_hash';
SET query_plan_optimize_join_order_algorithm='greedy';
SET query_plan_optimize_join_order_limit=1;
SET query_plan_join_swap_table=0;
SET optimize_move_to_prewhere=1;
SET enable_multiple_prewhere_read_steps=1;
-- Pinned (randomized in CI): the disable/re-enable thresholds this test asserts on.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7, join_runtime_filter_pass_ratio_threshold_for_disabling = 0.7,
    join_runtime_filter_blocks_to_skip_before_reenabling = 30;
-- Pinned (randomized in CI): without an exact set the join may take over the Bloom filter, and the dropped stream filter
-- counts its blocks as skipped, which Q7 expects to stay 0.
SET join_runtime_filter_exact_values_limit = 10000;
SET join_runtime_filter_min_probe_rows=0;
SET join_runtime_filter_size_from_hash_table_stats=0;
SET join_runtime_filter_from_fixed_hash_table=0;

-- 1 row in filter
SELECT count()
FROM customer, nation
WHERE
    c_nationkey = n_nationkey
    AND n_name = 'FRANCE'
    AND c_nationkey_copy = 6
SETTINGS join_runtime_filter_exact_values_limit = 100, max_block_size=10, max_threads=1, log_comment='Q1';

-- Check that most of the blocks were skipped
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBlocksSkipped'] > 10 * ProfileEvents['RuntimeFilterBlocksProcessed'] AS Passed,
    if (Passed, 'Ok', query_id || ' : ' || ProfileEvents::String)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
   type = 'QueryFinish' AND log_comment='Q1'
   AND current_database = currentDatabase() AND event_time > now() - INTERVAL 10 MINUTE;


-- 2 rows in exact set
SELECT count()
FROM customer, nation
WHERE
    c_nationkey = n_nationkey
    AND n_name IN ('FRANCE', 'GERMANY')
    AND c_nationkey_copy IN (6, 7)
SETTINGS join_runtime_filter_exact_values_limit = 100, max_block_size=10, max_threads=1, log_comment='Q2';


-- Check that most of the blocks were skipped
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBlocksSkipped'] > 10 * ProfileEvents['RuntimeFilterBlocksProcessed'] AS Passed,
    if (Passed, 'Ok', query_id || ' : ' || ProfileEvents::String)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
   type = 'QueryFinish' AND log_comment='Q2'
   AND current_database = currentDatabase() AND event_time > now() - INTERVAL 10 MINUTE;


-- 3 rows in bloom filter
SELECT count()
FROM customer, nation
WHERE
    c_nationkey = n_nationkey
    AND n_name IN ('FRANCE', 'GERMANY', 'ETHIOPIA')
    AND c_nationkey_copy IN (6, 7, 5)
SETTINGS join_runtime_filter_exact_values_limit=1, max_block_size=10, max_threads=1, log_comment='Q3';


-- Check that most of the blocks were skipped
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBlocksSkipped'] > 10 * ProfileEvents['RuntimeFilterBlocksProcessed'] AS Passed,
    if (Passed, 'Ok', query_id || ' : ' || ProfileEvents::String)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
   type = 'QueryFinish' AND log_comment='Q3'
   AND current_database = currentDatabase() AND event_time > now() - INTERVAL 10 MINUTE;


-- Too many rows in bloom filter
SELECT count()
FROM customer, numbers(2000) AS n
WHERE
    c_nationkey = n.number::Int32
SETTINGS join_runtime_filter_exact_values_limit=1, join_runtime_bloom_filter_bytes=100, max_block_size=10, max_threads=1, log_comment='Q4';


-- Check all blocks were skipped
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBlocksSkipped'] > 10 AND ProfileEvents['RuntimeFilterBlocksProcessed'] = 0 AS Passed,
    if (Passed, 'Ok', query_id || ' : ' || ProfileEvents::String)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
   type = 'QueryFinish' AND log_comment='Q4'
   AND current_database = currentDatabase() AND event_time > now() - INTERVAL 10 MINUTE;


-- ANTI JOIN with 1 row
SELECT count()
FROM (SELECT * FROM customer WHERE c_nationkey_copy != 6) AS c LEFT ANTI JOIN (SELECT * FROM nation WHERE n_name = 'FRANCE') AS n
ON
    c.c_nationkey = n.n_nationkey
SETTINGS join_runtime_filter_exact_values_limit = 100, max_block_size=10, max_threads=1, log_comment='Q5';


-- Check that most of the blocks were skipped
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBlocksSkipped'] > 10 * ProfileEvents['RuntimeFilterBlocksProcessed'] AS Passed,
    if (Passed, 'Ok', query_id || ' : ' || ProfileEvents::String)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
   type = 'QueryFinish' AND log_comment='Q5'
   AND current_database = currentDatabase() AND event_time > now() - INTERVAL 10 MINUTE;


-- ANTI JOIN with exact set
SELECT count()
FROM (SELECT * FROM customer WHERE c_nationkey_copy NOT IN (6,7)) AS c LEFT ANTI JOIN (SELECT * FROM nation WHERE n_name IN ('FRANCE', 'GERMANY')) AS n
ON
    c.c_nationkey = n.n_nationkey
SETTINGS join_runtime_filter_exact_values_limit = 100, max_block_size=10, max_threads=1, log_comment='Q6';


-- Check that most of the blocks were skipped
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBlocksSkipped'] > 10 * ProfileEvents['RuntimeFilterBlocksProcessed'] AS Passed,
    if (Passed, 'Ok', query_id || ' : ' || ProfileEvents::String)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
   type = 'QueryFinish' AND log_comment='Q6'
   AND current_database = currentDatabase() AND event_time > now() - INTERVAL 10 MINUTE;


-- Change pass ratio to >1 to turn of auto-disabling
SELECT count()
FROM customer, nation
WHERE
    c_nationkey = n_nationkey
    AND n_name = 'FRANCE'
    AND c_nationkey_copy = 6
SETTINGS join_runtime_filter_pass_ratio_threshold_for_disabling=3.14, max_block_size=10, max_threads=1, log_comment='Q7';


-- Check than no blocks were skipped
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBlocksSkipped'] = 0 AND ProfileEvents['RuntimeFilterBlocksProcessed'] > 0 AS Passed,
    if (Passed, 'Ok', query_id || ' : ' || ProfileEvents::String)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
   type = 'QueryFinish' AND log_comment='Q7'
   AND current_database = currentDatabase() AND event_time > now() - INTERVAL 10 MINUTE;
