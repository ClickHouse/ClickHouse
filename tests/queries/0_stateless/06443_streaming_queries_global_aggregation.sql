-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_global_aggregation (ts DateTime('UTC'), k UInt64, x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_global_aggregation VALUES
    ('2020-01-01 00:00:30', 1, 1), ('2020-01-01 00:00:20', 2, 2), ('2020-01-01 00:00:10', 1, 3), ('2020-01-01 00:00:40', 2, 4);

-- After a block of rows is read there is one row for every key of the block, with the values over all rows of the key so far.
SELECT k, count(), sum(x) FROM t_global_aggregation STREAM GROUP BY k LIMIT 2 SETTINGS max_threads = 1;

-- With one row per block every row gives the new values of its key.
SELECT k, count(), sum(x) FROM t_global_aggregation STREAM GROUP BY k LIMIT 4 SETTINGS max_threads = 1, max_block_size = 1;

-- Without keys there is one row per block.
SELECT count(), sum(x) FROM t_global_aggregation STREAM LIMIT 4 SETTINGS max_threads = 1, max_block_size = 1;

-- The rows of a key are counted together also when several threads run the query.
SELECT k, count() FROM t_global_aggregation STREAM WHERE k = 1 GROUP BY k LIMIT 2 SETTINGS max_threads = 4, max_block_size = 1;

-- The time of a result row is the largest time of the rows of its key so far: a row that comes late does not move it back.
SELECT k, timeAttribute(), max(timeAttribute()), count()
FROM t_global_aggregation STREAM WATERMARK FOR ts AS ts GROUP BY k LIMIT 4 SETTINGS max_threads = 1, max_block_size = 1;

-- HAVING filters the result rows one by one.
SELECT k, count() FROM t_global_aggregation STREAM GROUP BY k HAVING count() > 1 LIMIT 2 SETTINGS max_threads = 1, max_block_size = 1;

-- max_rows_to_group_by limits the number of keys.
SELECT k, count() FROM t_global_aggregation STREAM GROUP BY k LIMIT 1 SETTINGS max_rows_to_group_by = 1, max_threads = 1; -- { serverError TOO_MANY_ROWS }

-- A query above takes every result row as a new row: the earlier rows of a key are not taken back.
SELECT sum(c) FROM (SELECT k, count() AS c FROM t_global_aggregation STREAM GROUP BY k) LIMIT 4 SETTINGS max_threads = 1, max_block_size = 1;

-- The rows of a window aggregation can be aggregated again. A key comes once per window, so it is still one distinct key.
CREATE TABLE t_global_aggregation_windows (ts DateTime('UTC'), k UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_global_aggregation_windows VALUES ('2020-01-01 00:00:10', 1), ('2020-01-01 00:01:10', 1), ('2030-01-01 00:00:00', 0);

SELECT uniqExact(k)
FROM (SELECT k, count() FROM t_global_aggregation_windows STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k)
LIMIT 2 SETTINGS max_threads = 1;

DROP TABLE t_global_aggregation;
DROP TABLE t_global_aggregation_windows;
