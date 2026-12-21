-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_tumble_aggregation (ts DateTime('UTC'), k UInt64, x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- The last row is far in the future: it closes every window before it, and its own window stays open.
INSERT INTO t_tumble_aggregation VALUES
    ('2020-01-01 00:00:10', 1, 1), ('2020-01-01 00:00:20', 2, 2), ('2020-01-01 00:00:50', 1, 3),
    ('2020-01-01 00:01:10', 1, 4), ('2020-01-01 00:01:20', 2, 5),
    ('2020-01-01 00:03:05', 2, 6), ('2020-01-01 00:03:10', 1, 7),
    ('2030-01-01 00:00:00', 0, 0);

-- One row per window, in the order of the windows. A window without rows gives nothing.
-- The time of a result row is the end of its window minus one second.
SELECT windowStart(), windowEnd(), timeAttribute(), count(), sum(x)
FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE LIMIT 3;

-- One row per window and key.
SELECT k, windowStart(), count(), sum(x)
FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k HAVING k = 2 LIMIT 3;

-- Keys that compare equal are one key: positive and negative zero.
SELECT count()
FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY if(k = 1, toFloat64('0'), toFloat64('-0')) LIMIT 1;

-- Before the aggregation the time is the time of the input row.
SELECT windowStart(), max(timeAttribute()), count()
FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE WHERE timeAttribute() > '2020-01-01 00:00:15' LIMIT 3;

-- HAVING on an aggregate and on the window.
SELECT windowStart(), count()
FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE HAVING count() > 2 OR windowEnd() > '2020-01-01 00:03:00' LIMIT 2;

-- A bound selected under an alias in a subquery is a column for the query above.
SELECT window_start, c
FROM (SELECT windowStart() AS window_start, count() AS c FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE)
WHERE window_start >= '2020-01-01 00:01:00' LIMIT 2;

-- max_rows_to_group_by limits the keys of a window per thread: a window can hold up to max_rows_to_group_by * max_threads keys.
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k LIMIT 1 SETTINGS max_rows_to_group_by = 1, max_threads = 1; -- { serverError TOO_MANY_ROWS }

-- An aggregation needs a TUMBLE window, and takes no GROUP BY modifier or overflow mode that depends on the end of the input.
SELECT count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }
SELECT count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts HOP INTERVAL 2 MINUTE EVERY INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k WITH TOTALS; -- { serverError ILLEGAL_STREAM }
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k WITH ROLLUP; -- { serverError ILLEGAL_STREAM }
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k SETTINGS group_by_overflow_mode = 'any'; -- { serverError ILLEGAL_STREAM }

-- A row is late when the watermark has closed its window before the row arrives: such a row is dropped.
-- A row behind the watermark in a window that is still open is counted. With blocks of one row every row arrives on its own.
CREATE TABLE t_tumble_aggregation_late (ts DateTime('UTC'), x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_tumble_aggregation_late VALUES
    ('2020-01-01 00:00:10', 1), ('2020-01-01 00:02:10', 2), ('2020-01-01 00:00:20', 3), ('2020-01-01 00:02:05', 4), ('2030-01-01 00:00:00', 0);

SELECT windowStart(), count(), sum(x)
FROM t_tumble_aggregation_late STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE LIMIT 2
SETTINGS max_block_size = 1;

DROP TABLE t_tumble_aggregation;
DROP TABLE t_tumble_aggregation_late;
