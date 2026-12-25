-- Tags: no-random-merge-tree-settings
-- add_minmax_index_for_numeric_columns=0: More files

DROP TABLE IF EXISTS test_00961;

CREATE TABLE test_00961 (d Date, a String, b UInt8, x String, y Int8, z UInt32)
    ENGINE = MergeTree PARTITION BY d ORDER BY (a, b)
    SETTINGS index_granularity = 111,
    min_bytes_for_wide_part = 0,
    compress_marks = 0,
    compress_primary_key = 0,
    index_granularity_bytes = '10Mi',
    ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'basic',
    substream_naming_version = 'basic',
    -- Hash every column file name on both platforms so checksums match: macOS (case-insensitive FS)
    -- always hashes file names, so force Linux to do the same instead of keeping short plain names.
    replace_long_file_name_to_hash = 1,
    max_file_name_length = 0,
    auto_statistics_types = '',
    add_minmax_index_for_numeric_columns=0;

INSERT INTO test_00961 VALUES ('2000-01-01', 'Hello, world!', 123, 'xxx yyy', -123, 123456789);

SELECT
    name,
    table,
    hash_of_all_files,
    hash_of_uncompressed_files,
    uncompressed_hash_of_compressed_files
FROM system.parts
WHERE table = 'test_00961' and database = currentDatabase();

DROP TABLE test_00961;
