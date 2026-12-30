-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_two_phase_aggregation (ts DateTime('UTC'), p UInt8, x UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- The last row of every partition is far in the future: it closes every window before it.
INSERT INTO t_two_phase_aggregation VALUES
    ('2020-01-01 00:00:10', 0, 1), ('2020-01-01 00:00:20', 1, 2), ('2020-01-01 00:00:30', 2, 3), ('2020-01-01 00:00:40', 3, 4),
    ('2020-01-01 00:01:10', 0, 5), ('2020-01-01 00:01:20', 2, 6),
    ('2020-01-01 00:03:05', 1, 7), ('2020-01-01 00:03:10', 3, 8), ('2020-01-01 00:03:20', 3, 9),
    ('2030-01-01 00:00:00', 0, 0), ('2030-01-01 00:00:00', 1, 0), ('2030-01-01 00:00:00', 2, 0), ('2030-01-01 00:00:00', 3, 0);

-- Without keys a window has the rows of all partitions, also when several threads read the table.
SELECT windowStart(), count(), sum(x)
FROM t_two_phase_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE LIMIT 3
SETTINGS max_threads = 4;

-- A row that comes after a later row of its own partition is counted while another partition keeps the window open.
-- Partition 1 gets no later row, so the first window never closes. The rows that come in time have three keys, as many
-- as the limit allows: only the late rows can exceed it, and that ends the query.
CREATE TABLE t_two_phase_aggregation_late (ts DateTime('UTC'), p UInt8, k UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_two_phase_aggregation_late VALUES ('2020-01-01 00:00:10', 0, 1), ('2020-01-01 00:00:10', 1, 0);
INSERT INTO t_two_phase_aggregation_late VALUES ('2020-01-01 00:02:00', 0, 2);
INSERT INTO t_two_phase_aggregation_late VALUES ('2020-01-01 00:00:20', 0, 3), ('2020-01-01 00:00:30', 0, 4), ('2020-01-01 00:00:40', 0, 5);

SELECT windowStart(), k, count()
FROM t_two_phase_aggregation_late STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k
SETTINGS max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_block_size = 1, max_rows_to_group_by = 3; -- { serverError TOO_MANY_ROWS }

DROP TABLE t_two_phase_aggregation;
DROP TABLE t_two_phase_aggregation_late;
