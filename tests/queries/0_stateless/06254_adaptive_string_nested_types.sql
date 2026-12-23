DROP TABLE IF EXISTS nested_strings;
SET force_primary_key_reverse_order = 0;

-- The part contains no top-level `String`. Each nested string has its own layout and payload marks.
CREATE TABLE nested_strings
(
    i UInt64,
    city Nullable(String),
    labels Array(String),
    t Tuple(name String, code String),
    m Map(String, String)
)
ENGINE = MergeTree ORDER BY i
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 256,
    index_granularity_bytes = 0, min_compress_block_size = 256, max_compress_block_size = 1024,
    ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types',
    string_serialization_version = 'adaptive', propagate_types_serialization_versions_to_nested_types = 1,
    map_serialization_version_for_zero_level_parts = 'basic', map_serialization_version = 'with_buckets',
    map_buckets_strategy = 'constant', map_buckets_min_avg_size = 0, max_buckets_in_map = 2;

INSERT INTO nested_strings
WITH concat('name/', toString(number % 13)) AS name,
     if(number < 768, name, concat('id/', toString(number))) AS code
SELECT number, if(number % 5 = 0, NULL, code), if(number DIV 256 = 2, [], [code, name]),
       tuple(name, code), map('first', name, 'last', code)
FROM numbers(1071);

SELECT column, arrayCount(stream -> endsWith(stream, '.layout'), substreams)
FROM system.parts_columns WHERE database = currentDatabase() AND table = 'nested_strings' AND active AND column != 'i'
ORDER BY column;

-- Seeking to a granule of empty arrays must position the strings at the next non-empty array.
SELECT count(), countIf(labels != if(i < 768, [], [concat('id/', toString(i)), concat('name/', toString(i % 13))]))
FROM nested_strings WHERE i >= 513
SETTINGS max_threads = 1, max_block_size = 61, optimize_move_to_prewhere = 0, local_filesystem_read_prefetch = 0;

-- Reading a tuple alongside its children and their sizes shares the string streams.
SELECT i, city, city.size, t, t.code, t.code.size, m['last']
FROM nested_strings WHERE i IN (17, 258, 770, 1070)
ORDER BY i SETTINGS max_block_size = 37;

-- A merge writes map buckets independently. Each bucket can contain empty granules.
INSERT INTO nested_strings VALUES (1071, NULL, [], ('', ''), {});
OPTIMIZE TABLE nested_strings FINAL;
SELECT count(), countIf(m['last'] != t.code), countIf(m['first'] != t.name),
       countIf(city != t.code), countIf(labels.size != arrayMap(x -> length(x), labels))
FROM nested_strings SETTINGS max_block_size = 61;

-- With substream marks the reader can seek directly to a tuple element. With only column marks
-- it reads the entire tuple in order. Both readers must reach the following child at the same byte.
DROP TABLE IF EXISTS compact_strings;
CREATE TABLE compact_strings (batch UInt8, i UInt64, s String, t Tuple(name String, code String), `n.labels` Array(String))
ENGINE = MergeTree PARTITION BY batch ORDER BY i
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000,
    index_granularity = 256, index_granularity_bytes = 10485760, min_compress_block_size = 64, max_compress_block_size = 1024,
    ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types',
    string_serialization_version = 'adaptive', propagate_types_serialization_versions_to_nested_types = 1,
    share_nested_offsets = 1, write_marks_for_substreams_in_compact_parts = 1, compress_per_column_in_compact_parts = 1,
    compress_per_substream_in_compact_parts = 1;

INSERT INTO compact_strings SELECT 1, i, if(i < 256, 'one', t.name), t, labels FROM nested_strings;
ALTER TABLE compact_strings MODIFY SETTING write_marks_for_substreams_in_compact_parts = 0;
INSERT INTO compact_strings SELECT 2, i, if(i < 256, 'one', t.name), t, labels FROM nested_strings;

-- A new sibling borrows array offsets. Each missing string has length zero.
ALTER TABLE compact_strings ADD COLUMN `n.extra` Array(String);
SELECT batch, count(), sum(s.size), countIf(s != if(i < 256, 'one', t.name)),
       countIf(t.code.size != length(concat(t.code, ''))), countIf(n.labels.size != arrayMap(x -> length(x), n.labels)),
       countIf(n.extra.size != arrayMap(x -> toUInt64(0), n.labels))
FROM compact_strings GROUP BY batch ORDER BY batch;

DROP TABLE compact_strings;
DROP TABLE nested_strings;
