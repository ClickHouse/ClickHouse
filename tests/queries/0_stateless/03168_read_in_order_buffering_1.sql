-- Tags: no-parallel-replicas
-- The test checks only the pipeline of a single server.
SET explain_query_plan_default = 'legacy';
DROP TABLE IF EXISTS t_read_in_order_1;

CREATE TABLE t_read_in_order_1 (id UInt64, v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = '10M';

-- Use multiple parts so that PrefetchingConcatProcessor is not used
-- (it requires a single part). This test is about BufferChunks behavior.
SYSTEM STOP MERGES t_read_in_order_1;
INSERT INTO t_read_in_order_1 SELECT number, number FROM numbers(500000);
INSERT INTO t_read_in_order_1 SELECT number + 500000, number FROM numbers(500000);

SET max_threads = 8;
SET optimize_read_in_order = 1;
SET read_in_order_use_buffering = 1;
SET use_skip_indexes_for_top_k = 0;
SET use_top_k_dynamic_filtering = 0;
-- Per-block virtual rows are an alternative to chunk buffering for read-in-order; with them enabled
-- the pipeline drops BufferChunks. Pin to the default so a randomized run doesn't change the counts.
SET read_in_order_use_virtual_row_per_block = 0;

SELECT count() FROM
(
    EXPLAIN PIPELINE SELECT * FROM t_read_in_order_1 ORDER BY id
) WHERE explain LIKE '%BufferChunks%';

SELECT count() FROM
(
    EXPLAIN PIPELINE SELECT * FROM t_read_in_order_1 ORDER BY id LIMIT 10
) WHERE explain LIKE '%BufferChunks%';

SELECT count() FROM
(
    EXPLAIN PIPELINE SELECT * FROM t_read_in_order_1 WHERE v % 10 = 0 ORDER BY id LIMIT 10
) WHERE explain LIKE '%BufferChunks%';

SET read_in_order_use_buffering = 0;

SELECT count() FROM
(
    EXPLAIN PIPELINE SELECT * FROM t_read_in_order_1 ORDER BY id
) WHERE explain LIKE '%BufferChunks%';

SELECT count() FROM
(
    EXPLAIN PIPELINE SELECT * FROM t_read_in_order_1 ORDER BY id LIMIT 10
) WHERE explain LIKE '%BufferChunks%';

SELECT count() FROM
(
    EXPLAIN PIPELINE SELECT * FROM t_read_in_order_1 WHERE v % 10 = 0 ORDER BY id LIMIT 10
) WHERE explain LIKE '%BufferChunks%';

DROP TABLE t_read_in_order_1;
