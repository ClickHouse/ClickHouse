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

DROP TABLE t_hop_aggregation;
