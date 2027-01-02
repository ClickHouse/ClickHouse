-- Tags: no-parallel-replicas
-- The trivial LIMIT block size reduction is deferred to `ReadFromMergeTree` for `MergeTree`, but a `STREAM` read builds
-- `StreamFromMergeTree`, which does not see the LIMIT. It must still read one-row blocks instead of all wide rows at once.

SET enable_streaming_queries = 1;

DROP TABLE IF EXISTS t_stream_limit;
CREATE TABLE t_stream_limit (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    enable_block_number_column = 1, enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset',
    index_granularity = 8192, index_granularity_bytes = '100Mi';

INSERT INTO t_stream_limit SELECT number, repeat('x', 65536) FROM numbers(256)
SETTINGS max_block_size = 256, max_insert_block_size = 256,
    min_insert_block_size_rows = 256, min_insert_block_size_bytes = 0;

SELECT s = repeat('x', 65536) FROM t_stream_limit STREAM BOUNDED UNORDERED LIMIT 1
SETTINGS max_threads = 1, max_memory_usage = '8Mi',
    preferred_block_size_bytes = 0, preferred_max_column_in_block_size_bytes = 0,
    use_query_condition_cache = 0;

DROP TABLE t_stream_limit;
