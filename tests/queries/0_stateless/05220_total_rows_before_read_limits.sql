-- Tags: no-parallel-replicas

-- The totals are published before the query reads anything, but `max_rows_to_read` counts the total of
-- a read only once that read runs: the reads a query never starts must not reject it.

SET enable_parallel_replicas = 0, read_overflow_mode = 'throw';

DROP TABLE IF EXISTS t_parts;
DROP TABLE IF EXISTS t_one;
DROP TABLE IF EXISTS t_single;
DROP TABLE IF EXISTS t_asc;
-- Local disk: on object storage one thread reads all the parts of a table with one source, and a read in order
-- splits a single part among the threads, so other reads would start.
CREATE TABLE t_parts (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8, storage_policy = 'default';
SYSTEM STOP MERGES t_parts;
INSERT INTO t_parts SELECT number, 'a' FROM numbers(1000);
INSERT INTO t_parts SELECT 1000 + number, 'b' FROM numbers(1000);
INSERT INTO t_parts SELECT 2000 + number, 'c' FROM numbers(1000);
INSERT INTO t_parts SELECT 3000 + number, 'd' FROM numbers(1000);
CREATE TABLE t_one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 'default';
INSERT INTO t_one SELECT number FROM numbers(4000);
CREATE TABLE t_single (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8, storage_policy = 'default';
INSERT INTO t_single SELECT number, 'a' FROM numbers(4000);
CREATE TABLE t_asc (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8, storage_policy = 'default';
SYSTEM STOP MERGES t_asc;
INSERT INTO t_asc SELECT number FROM numbers(1000);
INSERT INTO t_asc SELECT 1000 + number FROM numbers(1000);

-- A read in order with virtual rows stops at the limit and never starts the parts it does not reach.
SELECT k, v FROM t_parts WHERE v != 'z' ORDER BY k LIMIT 3
SETTINGS max_rows_to_read = 2000, optimize_read_in_order = 1, read_in_order_use_virtual_row = 1,
    read_in_order_use_virtual_row_per_block = 0, max_threads = 3;

-- With one thread the limit is reached in the first branch, and the second one, reading its parts one by one,
-- starts only the first.
SELECT count() FROM (SELECT * FROM (SELECT k FROM t_one UNION ALL SELECT k FROM t_parts) LIMIT 1)
SETTINGS max_rows_to_read = 6000, max_threads = 1;

-- The same through `remote`: the initiator counts every total the shard sends for its own limits.
SELECT count() FROM remote('127.0.0.1', view(
    SELECT * FROM (SELECT k FROM {CLICKHOUSE_DATABASE:Identifier}.t_one UNION ALL SELECT k FROM {CLICKHOUSE_DATABASE:Identifier}.t_parts) LIMIT 1
    SETTINGS max_rows_to_read = 0, max_threads = 1))
SETTINGS max_rows_to_read = 6000, max_threads = 1, prefer_localhost_replica = 0;

-- A read that runs counts its whole total, so the estimate rejects the query before it reads that much.
SELECT k FROM t_single WHERE v != 'z' ORDER BY k LIMIT 3
SETTINGS max_rows_to_read = 2000, optimize_read_in_order = 1, read_in_order_use_virtual_row = 1,
    read_in_order_use_virtual_row_per_block = 0, max_threads = 3; -- { serverError TOO_MANY_ROWS }

-- The client is shown the limit once, but each reader of a read in order counts its own total, so the estimate
-- of the reader that runs rejects a query that would take 6 s.
SELECT k, sleepEachRow(0.2) FROM (SELECT k FROM t_asc ORDER BY k LIMIT 30) FORMAT Null
SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, read_in_order_use_virtual_row_per_block = 0,
    max_threads = 1, max_block_size = 8, max_estimated_execution_time = 1, timeout_before_checking_execution_speed = 1; -- { serverError TOO_SLOW }

-- A query that reads more than the limit is still rejected.
SELECT count() FROM (SELECT k FROM t_one UNION ALL SELECT k FROM t_parts) SETTINGS max_rows_to_read = 6000, max_threads = 1; -- { serverError TOO_MANY_ROWS }

DROP TABLE t_parts;
DROP TABLE t_one;
DROP TABLE t_single;
DROP TABLE t_asc;
