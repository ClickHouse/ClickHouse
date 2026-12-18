-- Assert that `SingleBuffer` merges of striped `Compact` parts do not amplify `ReadBufferFromFileDescriptorReadBytes` relative to `ReadCompressedBytes`.

DROP TABLE IF EXISTS t_compact_merge_buf;

CREATE TABLE t_compact_merge_buf
(
    id UInt64,
    payload SimpleAggregateFunction(anyLast, String) CODEC(NONE),
    v SimpleAggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree
ORDER BY id
SETTINGS
    index_granularity = 256,
    index_granularity_bytes = 131072,
    min_bytes_for_wide_part = '10G',
    min_rows_for_wide_part = 1000000000,
    compact_parts_max_granules_to_buffer = 128,
    compact_parts_max_bytes_to_buffer = '128M',
    compact_parts_merge_max_bytes_to_prefetch_part = '16M',
    min_merge_bytes_to_use_direct_io = '10G',
    compress_per_column_in_compact_parts = 1,
    write_marks_for_substreams_in_compact_parts = 1,
    ratio_of_defaults_for_sparse_serialization = 1,
    auto_statistics_types = '',
    prewarm_mark_cache = 0,
    prewarm_primary_key_cache = 0;

SYSTEM STOP MERGES t_compact_merge_buf;

INSERT INTO t_compact_merge_buf SELECT number, repeat(toString(number % 10), 32), 1 FROM numbers(32768);
INSERT INTO t_compact_merge_buf SELECT number, repeat(toString((number + 1) % 10), 32), 2 FROM numbers(32768);

SYSTEM START MERGES t_compact_merge_buf;
OPTIMIZE TABLE t_compact_merge_buf FINAL;

SELECT count(), sum(v) FROM t_compact_merge_buf;

SYSTEM FLUSH LOGS part_log;

SELECT
    count() >= 1,
    sum(ProfileEvents['ReadCompressedBytes']) > 2000000,
    sum(ProfileEvents['ReadBufferFromFileDescriptorReadBytes']) <= sum(ProfileEvents['ReadCompressedBytes']) * 2
FROM system.part_log
WHERE event_date >= yesterday()
    AND database = currentDatabase()
    AND table = 't_compact_merge_buf'
    AND event_type = 'MergeParts';

DROP TABLE t_compact_merge_buf;
