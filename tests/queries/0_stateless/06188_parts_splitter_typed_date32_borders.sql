-- Date32 arithmetic can store days outside the calendar. Interpreting an index value
-- as an integer literal and casting it back treats it as seconds or clamps it.
SET max_threads = 2, max_block_size = 64, force_primary_key_reverse_order = 0,
    enable_parallel_replicas = 0, optimize_read_in_window_order = 1,
    query_plan_reuse_storage_ordering_for_window_functions = 1,
    optimize_sorting_by_input_stream_properties = 1, optimize_read_in_order = 1,
    date_time_overflow_behavior = 'ignore', allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_border;
CREATE TABLE t_border (k Date32, n UInt64) ENGINE = MergeTree ORDER BY (k, n)
SETTINGS index_granularity = 16, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0;

-- The left chunk passes in full. The right straddles the same border and needs the row predicate.
INSERT INTO t_border
SELECT if(number < 16, toDate32('1970-01-01'), toDate32('9999-12-31') + intDiv(number, 16)), number
FROM numbers(64);

SELECT countIf(explain LIKE '%FilterSortedStreamByRange%'), countIf(explain LIKE '%(key range)%')
FROM (EXPLAIN PIPELINE SELECT n, sum(n) OVER (PARTITION BY k ORDER BY n) FROM t_border);

SELECT count(), uniqExact(n), sum(s)
FROM (SELECT n, sum(n) OVER (PARTITION BY k ORDER BY n) AS s FROM t_border);
SELECT count(), uniqExact(n), sum(s)
FROM (SELECT n, sum(n) OVER (PARTITION BY k ORDER BY n) AS s FROM t_border)
SETTINGS max_block_size = 11;
DROP TABLE t_border;

-- Also exercise the lower end of the calendar inside a composite key.
CREATE TABLE t_border (k Tuple(LowCardinality(Date32), UInt64), n UInt64) ENGINE = MergeTree ORDER BY (k, n)
SETTINGS index_granularity = 16, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_border
SELECT (toDate32('0000-01-01') - toInt32(4) + toInt32(intDiv(number, 16)), 0), number
FROM numbers(64);

SELECT countIf(explain LIKE '%FilterSortedStreamByRange%'), countIf(explain LIKE '%(key range)%')
FROM (EXPLAIN PIPELINE SELECT n, sum(n) OVER (PARTITION BY k ORDER BY n) FROM t_border);

SELECT count(), uniqExact(n), sum(s)
FROM (SELECT n, sum(n) OVER (PARTITION BY k ORDER BY n) AS s FROM t_border);
DROP TABLE t_border;
