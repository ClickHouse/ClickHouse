-- `distinctJSONPaths` reads only the paths of a `JSON` column out of the data part, through the
-- distinct-paths subcolumn (the `optimize_functions_to_subcolumns` rewrite). Which substreams that read
-- enumerates depends on the shared data layout of the part, but the paths it reports must not: all four
-- layouts, and the `object_serialization_version = 'v3'` requirement for choosing one, are documented in
-- docs/reference/data-types/newjson.mdx, section "Shared data structure in MergeTree parts".
-- `distinctJSONPaths` is documented to return the sorted list of paths
-- (docs/reference/functions/aggregate-functions/distinctJSONPaths.mdx), so the order is asserted as is.

-- The rewrite to the distinct-paths subcolumn is the surface under test, and the randomizer flips it.
SET optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS t_dp_map;
DROP TABLE IF EXISTS t_dp_buckets;
DROP TABLE IF EXISTS t_dp_advanced;
DROP TABLE IF EXISTS t_dp_advanced_chunked;
DROP TABLE IF EXISTS t_dp_advanced_compact;

-- `max_dynamic_paths = 0` sends every path of the column to shared data, so shared data is what is read.
-- The main and the small-part version are pinned to the same value in every table below, so the part
-- gets that layout whether or not it counts as a small part; the part type, the bucket count and the
-- granularity are pinned as well, because the randomizer sets all of these.

CREATE TABLE t_dp_map (id UInt64, j JSON(max_dynamic_paths = 0)) ENGINE = MergeTree ORDER BY id
SETTINGS object_serialization_version = 'v3',
    object_shared_data_serialization_version = 'map', object_shared_data_serialization_version_for_small_parts = 'map',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192;

CREATE TABLE t_dp_buckets (id UInt64, j JSON(max_dynamic_paths = 0)) ENGINE = MergeTree ORDER BY id
SETTINGS object_serialization_version = 'v3',
    object_shared_data_serialization_version = 'map_with_buckets', object_shared_data_serialization_version_for_small_parts = 'map_with_buckets',
    object_shared_data_buckets_for_wide_part = 2,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192;

CREATE TABLE t_dp_advanced (id UInt64, j JSON(max_dynamic_paths = 0)) ENGINE = MergeTree ORDER BY id
SETTINGS object_serialization_version = 'v3',
    object_shared_data_serialization_version = 'advanced', object_shared_data_serialization_version_for_small_parts = 'advanced',
    object_shared_data_buckets_for_wide_part = 2,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192;

CREATE TABLE t_dp_advanced_chunked (id UInt64, j JSON(max_dynamic_paths = 0)) ENGINE = MergeTree ORDER BY id
SETTINGS object_serialization_version = 'v3',
    object_shared_data_serialization_version = 'advanced_chunked', object_shared_data_serialization_version_for_small_parts = 'advanced_chunked',
    object_shared_data_buckets_for_wide_part = 2, object_shared_data_target_chunk_rows = 4,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192;

-- A Compact part reads the shared data structure through the specialized prefix and suffix substreams,
-- which needs the per-substream marks of `write_marks_for_substreams_in_compact_parts`.
CREATE TABLE t_dp_advanced_compact (id UInt64, j JSON(max_dynamic_paths = 0)) ENGINE = MergeTree ORDER BY id
SETTINGS object_serialization_version = 'v3',
    object_shared_data_serialization_version = 'advanced', object_shared_data_serialization_version_for_small_parts = 'advanced',
    object_shared_data_buckets_for_compact_part = 2, write_marks_for_substreams_in_compact_parts = 1,
    min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 8192;

INSERT INTO t_dp_map SELECT number, toJSONString(map('a', number, 'b', number + 1)) FROM numbers(10);
INSERT INTO t_dp_buckets SELECT number, toJSONString(map('a', number, 'b', number + 1)) FROM numbers(10);
INSERT INTO t_dp_advanced SELECT number, toJSONString(map('a', number, 'b', number + 1)) FROM numbers(10);
INSERT INTO t_dp_advanced_chunked SELECT number, toJSONString(map('a', number, 'b', number + 1)) FROM numbers(10);
INSERT INTO t_dp_advanced_compact SELECT number, toJSONString(map('a', number, 'b', number + 1)) FROM numbers(10);

-- Every layout stores the same two paths for the same ten rows, so every line is `['a','b'] 10 45`.
SELECT 'map', distinctJSONPaths(j), count(), sum(j.a::UInt64) FROM t_dp_map;
SELECT 'map_with_buckets', distinctJSONPaths(j), count(), sum(j.a::UInt64) FROM t_dp_buckets;
SELECT 'advanced wide', distinctJSONPaths(j), count(), sum(j.a::UInt64) FROM t_dp_advanced;
SELECT 'advanced_chunked wide', distinctJSONPaths(j), count(), sum(j.a::UInt64) FROM t_dp_advanced_chunked;
SELECT 'advanced compact', distinctJSONPaths(j), count(), sum(j.a::UInt64) FROM t_dp_advanced_compact;

DROP TABLE t_dp_advanced_compact;
DROP TABLE t_dp_advanced_chunked;
DROP TABLE t_dp_advanced;
DROP TABLE t_dp_buckets;
DROP TABLE t_dp_map;
