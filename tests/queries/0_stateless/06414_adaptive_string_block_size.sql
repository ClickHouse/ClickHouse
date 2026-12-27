DROP TABLE IF EXISTS adaptive_blocks;
DROP TABLE IF EXISTS plain_blocks;

SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 1048576, preferred_max_column_in_block_size_bytes = 0;
SET optimize_functions_to_subcolumns = 0, use_columns_cache = 0, use_uncompressed_cache = 0;
SET force_primary_key_reverse_order = 0, enable_parallel_replicas = 0;

CREATE TABLE adaptive_blocks (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 2048, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '',
    serialization_info_version = 'with_types', string_serialization_version = 'adaptive',
    ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE plain_blocks AS adaptive_blocks SETTINGS string_serialization_version = 'with_size_stream';

-- The adaptive reader can return the first granule as a `ColumnConst`. Each later granule
-- contains 2 MiB of distinct strings, so the 1 MiB target allows one granule per block.
INSERT INTO plain_blocks
SELECT number, if(number < 2048, repeat('a', 1024), leftPad(toString(number), 1024, 'b'))
FROM numbers(65536);
INSERT INTO adaptive_blocks SELECT * FROM plain_blocks;

SELECT max(blockSize()) <= 2048, sum(length(s)) FROM plain_blocks SETTINGS max_memory_usage = 50000000;
SELECT max(blockSize()) <= 2048, sum(length(s)) FROM adaptive_blocks SETTINGS max_memory_usage = 50000000;

DROP TABLE adaptive_blocks;
DROP TABLE plain_blocks;
