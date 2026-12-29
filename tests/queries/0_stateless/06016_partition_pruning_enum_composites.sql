-- https://github.com/ClickHouse/ClickHouse/issues/136314
-- Store the `Enum` labels and their numeric values as strings in separate partitions.
-- The pruned query must return the same key as the full scan while reading only one partition.
SET optimize_use_implicit_projections = 0;
SET use_query_condition_cache = 0;

CREATE TABLE prune_array_enum (k Array(String))
ENGINE = MergeTree PARTITION BY cityHash64(k) ORDER BY tuple();
INSERT INTO prune_array_enum VALUES (['a']), (['1']);

SELECT k FROM prune_array_enum WHERE k = [CAST('a' AS Enum8('a' = 1))]
SETTINGS use_partition_pruning = 0;
SELECT k FROM prune_array_enum WHERE k = [CAST('a' AS Enum8('a' = 1))]
SETTINGS use_partition_pruning = 1, max_partitions_to_read = 1;

DROP TABLE prune_array_enum;

CREATE TABLE prune_tuple_enum (k Tuple(String, String))
ENGINE = MergeTree PARTITION BY cityHash64(k) ORDER BY tuple();
INSERT INTO prune_tuple_enum VALUES (('a', 'b')), (('-2', '300'));

SELECT k FROM prune_tuple_enum
WHERE k = (CAST('a' AS Enum8('a' = -2)), CAST('b' AS Enum16('b' = 300)))
SETTINGS use_partition_pruning = 0;
SELECT k FROM prune_tuple_enum
WHERE k = (CAST('a' AS Enum8('a' = -2)), CAST('b' AS Enum16('b' = 300)))
SETTINGS use_partition_pruning = 1, max_partitions_to_read = 1;

DROP TABLE prune_tuple_enum;

CREATE TABLE prune_nested_enum (k Array(Nullable(Tuple(String, String))))
ENGINE = MergeTree PARTITION BY cityHash64(k) ORDER BY tuple();
INSERT INTO prune_nested_enum VALUES ([('a', 'b')]), ([('-2', '300')]);

WITH CAST([('a', 'b')], 'Array(Nullable(Tuple(Enum8(\'a\' = -2), Enum16(\'b\' = 300))))') AS v
SELECT k FROM prune_nested_enum WHERE k = v
SETTINGS use_partition_pruning = 0;

WITH CAST([('a', 'b')], 'Array(Nullable(Tuple(Enum8(\'a\' = -2), Enum16(\'b\' = 300))))') AS v
SELECT k FROM prune_nested_enum WHERE k = v
SETTINGS use_partition_pruning = 1, max_partitions_to_read = 1;

DROP TABLE prune_nested_enum;
