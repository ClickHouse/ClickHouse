DROP TABLE IF EXISTS adaptive_strings;
SET max_threads = 1, max_block_size = 4096, preferred_block_size_bytes = 0, enable_lazy_columns_replication = 0;
SET force_primary_key_reverse_order = 0, use_columns_cache = 0, apply_string_filters_during_scan = 1, enable_parallel_replicas = 0;

CREATE TABLE adaptive_strings
(
    k String, i UInt64, narrow String, mixed String, mostly_plain String,
    identifier String, path String, bound String
)
ENGINE = MergeTree ORDER BY (k, i)
SETTINGS index_granularity = 512, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types',
    string_serialization_version = 'adaptive';

-- The first granule defines 128 keys. The remaining granules reference IDs 120 to 127.
-- Direct strings appear before, between and after indexed runs in the same block.
INSERT INTO adaptive_strings
WITH number DIV 512 AS g, leftPad(toString(number), 6, '0') AS id, concat('p', toString(number)) AS unique_path
SELECT if(g < 4, 'Paris', 'Rome'), number,
       concat('tag', toString(if(g = 0, number % 128, 120 + number % 8))),
       if(g IN (0, 3, 7), unique_path, repeat(toString(number % 3), 32)),
       if(g = 4, toString(number % 2), unique_path),
       if(number % 4, '', id), if(number % 64, '', unique_path),
       multiIf(g = 0, if(number % 2, 'a', 'z'),
               g = 5, concat(repeat('a', 64), '1'),
               g = 6, concat(repeat('a', 64), '0'),
               g = 7, concat(repeat('z', 64), '9'), repeat('m', 65))
FROM numbers(4096);

WITH i DIV 512 AS g, concat('p', toString(i)) AS unique_path
SELECT countIf(mixed != if(g IN (0, 3, 7), unique_path, repeat(toString(i % 3), 32))),
       countIf(mostly_plain != if(g = 4, toString(i % 2), unique_path)),
       countIf(identifier != if(i % 4, '', leftPad(toString(i), 6, '0'))),
       countIf(path != if(i % 64, '', unique_path)),
       countIf(narrow != concat('tag', toString(if(g = 0, i % 128, 120 + i % 8))))
FROM adaptive_strings;

-- Two comparisons of the same length need the original value for both predicates.
SELECT sum(narrow.size = 5), sum(narrow.size > 5) FROM adaptive_strings;
SELECT countIf(narrow != concat('tag', toString(120 + i % 8))), sum(narrow.size)
FROM adaptive_strings PREWHERE i >= 1500 SETTINGS max_block_size = 83;

-- Later truncated bounds can lie inside or outside the extrema seen so far.
SELECT min(bound), length(max(bound)), right(max(bound), 1) FROM adaptive_strings;
SELECT min(bound) FROM adaptive_strings;
SELECT right(max(bound), 1) FROM adaptive_strings;

-- Parallel readers share bounds only with readers of the same column.
SELECT min(k), max(k), min(bound), right(max(bound), 1)
FROM adaptive_strings SETTINGS max_threads = 4, max_block_size = 512, merge_tree_min_rows_for_concurrent_read = 512;
SELECT right(min(bound), 1), right(max(bound), 1) FROM adaptive_strings WHERE i >= 2560 AND i < 3584;

-- Two granules fit in a constant block. A block spanning both cities needs both values.
SELECT sum(isConstant(k)), uniqExact(k) FROM adaptive_strings SETTINGS max_block_size = 1024;
SELECT sum(isConstant(k)), uniqExact(k) FROM adaptive_strings SETTINGS max_block_size = 4096;
SELECT sum(k.size > 4) FROM adaptive_strings;
SELECT k, count(), min(i), max(i) FROM adaptive_strings GROUP BY k ORDER BY k SETTINGS max_block_size = 512;
OPTIMIZE TABLE adaptive_strings FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT k, count(), countIf(identifier != ''), countIf(path != '') FROM adaptive_strings GROUP BY k ORDER BY k;

-- A later default needs the original length even when only the comparison appears in `PREWHERE`.
ALTER TABLE adaptive_strings ADD COLUMN n UInt64 DEFAULT mixed.size;
SELECT min(n), max(n), count() FROM adaptive_strings PREWHERE mixed.size > 6;

DROP TABLE adaptive_strings;
