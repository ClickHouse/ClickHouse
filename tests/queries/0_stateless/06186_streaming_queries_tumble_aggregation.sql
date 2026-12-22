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

-- GROUP BY ALL takes the keys from the SELECT list. The start of the window is not one of them.
SELECT k, windowStart(), sum(x)
FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY ALL HAVING k = 2 LIMIT 3;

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

-- max_rows_to_group_by limits the keys of the windows that are still open.
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k LIMIT 1 SETTINGS max_rows_to_group_by = 1, max_threads = 1; -- { serverError TOO_MANY_ROWS }

-- An aggregation needs a TUMBLE window, and takes no GROUP BY modifier or overflow mode that depends on the end of the input.
SELECT count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }
SELECT count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts HOP INTERVAL 2 MINUTE EVERY INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k WITH TOTALS; -- { serverError ILLEGAL_STREAM }
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k WITH ROLLUP; -- { serverError ILLEGAL_STREAM }
SELECT k, count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k SETTINGS group_by_overflow_mode = 'any'; -- { serverError ILLEGAL_STREAM }

-- timeAttribute() cannot be in a GROUP BY key: in the result it is the time of the window, not of an input row.
SELECT count() FROM t_tumble_aggregation STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY toSecond(timeAttribute()); -- { serverError ILLEGAL_STREAM }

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

-- Rows of a window that is already closed do not wait for the next watermark: they are dropped when they arrive,
-- so their keys do not add up for max_rows_to_group_by.
CREATE TABLE t_tumble_aggregation_late_keys (ts DateTime('UTC'), k UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_tumble_aggregation_late_keys VALUES ('2030-01-01 00:00:00', 0);
INSERT INTO t_tumble_aggregation_late_keys SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + 60 * number, number + 1 FROM numbers(10);
INSERT INTO t_tumble_aggregation_late_keys VALUES ('2031-01-01 00:00:00', 0);

SELECT windowStart(), k, count()
FROM t_tumble_aggregation_late_keys STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k LIMIT 1
SETTINGS max_block_size = 1, max_threads = 1, max_rows_to_group_by = 2;

-- max_rows_to_group_by also holds while the watermark stands still: all rows are of one time, so no window is closed.
CREATE TABLE t_tumble_aggregation_keys (ts DateTime('UTC'), k UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_tumble_aggregation_keys SELECT toDateTime('2020-01-01 00:00:10', 'UTC'), number FROM numbers(10);

SELECT k, count() FROM t_tumble_aggregation_keys STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY k LIMIT 1 SETTINGS max_rows_to_group_by = 1, max_threads = 1; -- { serverError TOO_MANY_ROWS }

-- A key that several partitions have is one key for max_rows_to_group_by, also when several threads read the table.
-- The rows of the future are filtered out: they close the window and bring no key.
CREATE TABLE t_tumble_aggregation_same_key (ts DateTime('UTC'), p UInt8, k UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_tumble_aggregation_same_key VALUES
    ('2020-01-01 00:00:10', 0, 1), ('2020-01-01 00:00:20', 1, 1), ('2030-01-01 00:00:00', 0, 0), ('2030-01-01 00:00:00', 1, 0);

SELECT windowStart(), k, count()
FROM t_tumble_aggregation_same_key STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE WHERE ts < '2025-01-01 00:00:00' GROUP BY k LIMIT 1
SETTINGS max_threads = 2, max_rows_to_group_by = 1;

DROP TABLE t_tumble_aggregation;
DROP TABLE t_tumble_aggregation_late;
DROP TABLE t_tumble_aggregation_late_keys;
DROP TABLE t_tumble_aggregation_keys;
DROP TABLE t_tumble_aggregation_same_key;
