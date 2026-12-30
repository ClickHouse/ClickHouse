-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_hop_aggregation (ts DateTime('UTC'), k UInt64, x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- The last row is far in the future: it closes every window before it, and its own windows stay open.
INSERT INTO t_hop_aggregation VALUES
    ('2020-01-01 00:00:01', 1, 1), ('2020-01-01 00:00:03', 2, 2), ('2020-01-01 00:00:05', 1, 4), ('2020-01-01 00:00:09', 1, 8),
    ('2030-01-01 00:00:00', 0, 0);

-- Windows overlap: a row is in every window that covers its time. A window without rows gives nothing.
SELECT windowStart(), windowEnd(), count(), sum(x)
FROM t_hop_aggregation STREAM WATERMARK FOR ts AS ts HOP INTERVAL 4 SECOND EVERY INTERVAL 2 SECOND LIMIT 6;

-- The size of a window does not have to be a multiple of its slide.
SELECT windowStart(), windowEnd(), count(), sum(x)
FROM t_hop_aggregation STREAM WATERMARK FOR ts AS ts HOP INTERVAL 3 SECOND EVERY INTERVAL 2 SECOND LIMIT 6;

-- One row per window and key.
SELECT k, windowStart(), count(), sum(x)
FROM t_hop_aggregation STREAM WATERMARK FOR ts AS ts HOP INTERVAL 4 SECOND EVERY INTERVAL 2 SECOND GROUP BY k HAVING k = 1 LIMIT 6;

-- A row that comes out of order is dropped from the windows that the watermark has already closed,
-- and is counted in the windows that are still open. With blocks of one row every row arrives on its own.
CREATE TABLE t_hop_aggregation_late (ts DateTime('UTC'))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_hop_aggregation_late VALUES ('2020-01-01 00:00:01'), ('2020-01-01 00:00:06'), ('2020-01-01 00:00:02'), ('2020-01-01 00:00:20');

SELECT windowStart(), count()
FROM t_hop_aggregation_late STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND EVERY INTERVAL 5 SECOND LIMIT 2
SETTINGS max_block_size = 1, max_threads = 1;

-- max_rows_to_group_by limits the keys that the open windows hold, in all threads together. With blocks of one row
-- no second has more than one key, and the windows of ten seconds hold ten.
CREATE TABLE t_hop_aggregation_keys (ts DateTime('UTC'), k UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_hop_aggregation_keys SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number, number FROM numbers(10);
INSERT INTO t_hop_aggregation_keys VALUES ('2020-01-01 00:00:30', 30);

SELECT windowStart(), k, count()
FROM t_hop_aggregation_keys STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND EVERY INTERVAL 1 SECOND
GROUP BY k HAVING windowStart() = '2020-01-01 00:00:00' LIMIT 10
SETTINGS max_rows_to_group_by = 2, max_block_size = 1, max_threads = 16; -- { serverError TOO_MANY_ROWS }

DROP TABLE t_hop_aggregation;
DROP TABLE t_hop_aggregation_late;
DROP TABLE t_hop_aggregation_keys;
