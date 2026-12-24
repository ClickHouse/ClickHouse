DROP TABLE IF EXISTS small_string_dictionary;
SET force_primary_key_reverse_order = 0, enable_parallel_replicas = 0, use_columns_cache = 0;

CREATE TABLE small_string_dictionary
(
    i UInt32,
    at_limit String,
    over_bytes String,
    tags String,
    labels Array(String),
    split Array(String)
)
ENGINE = MergeTree ORDER BY i
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 1024,
    index_granularity_bytes = 0, ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'with_types', string_serialization_version = 'adaptive',
    propagate_types_serialization_versions_to_nested_types = 1;

-- The first 256 keys are distinct. All 1,024 keys and their offsets take exactly 64 KiB.
-- Rotate the keys to change the order of their local IDs. One extra byte on key zero exceeds
-- the byte limit. The last mark contains a single row.
INSERT INTO small_string_dictionary
WITH number DIV 1024 AS g, number % 1024 AS r, (r + g) % 1024 AS id, rightPad(toString(id), 56, 'x') AS key
SELECT number, key, concat(key, if(id = 0, 'y', '')), if(r < 256, toString(r), ''),
       if(g % 2, [], [toString(g + r % 2)]), multiIf(g = 0, ['seed'], g = 2, [toString(r)], [])
FROM numbers(3073);

-- All marks of one dictionary have the same payload offset. After the empty arrays in mark 1,
-- `labels` adds two disjoint keys and `split` exceeds the key limit by one.
SELECT uniqExact(`at_limit.mark`), uniqExact(`over_bytes.mark`) > 1, uniqExact(`tags.mark`),
       uniqExact(`labels.mark`), uniqExactIf(`split.mark`, mark_number IN (0, 2)),
       uniqExactIf(`split.mark`, mark_number IN (1, 2))
FROM mergeTreeIndex(currentDatabase(), small_string_dictionary, with_marks = 1)
WHERE rows_in_granule > 0;

-- A seek into the empty arrays has to work whether the next granule extends or closes the dictionary.
WITH i DIV 1024 AS g, i % 1024 AS r
SELECT count(), countIf(at_limit != rightPad(toString((r + g) % 1024), 56, 'x')),
       countIf(tags != if(r < 256, toString(r), '')),
       countIf(labels != if(g = 2, [toString(g + r % 2)], [])),
       countIf(split != if(g = 2, [toString(r)], []))
FROM small_string_dictionary WHERE i > 1024
SETTINGS max_threads = 1, max_block_size = 123, optimize_move_to_prewhere = 0;

DROP TABLE small_string_dictionary;
