-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_streaming_correlated_subquery (ts DateTime64(3), x UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_correlated_subquery VALUES
    ('2020-01-01 00:00:10.000', 1),
    ('2020-01-01 00:00:20.000', 2),
    ('2020-01-01 00:00:30.000', 3);

-- A bounded stream can be the outer table of a correlated subquery that is run without the in-memory buffer.
SELECT x, (SELECT count() FROM numbers(5) WHERE number < t_streaming_correlated_subquery.x)
FROM t_streaming_correlated_subquery STREAM BOUNDED
ORDER BY x
SETTINGS correlated_subqueries_use_in_memory_buffer = 0;
