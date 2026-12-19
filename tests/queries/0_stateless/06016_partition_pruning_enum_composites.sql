SET optimize_use_implicit_projections = 0;

CREATE TABLE prune_array_enum (k Array(String))
ENGINE = MergeTree PARTITION BY cityHash64(k) ORDER BY tuple();
INSERT INTO prune_array_enum VALUES (['a']);

SELECT count() FROM prune_array_enum WHERE k = [CAST('a' AS Enum8('a' = 1))]
SETTINGS use_partition_pruning = 0;
SELECT count() FROM prune_array_enum WHERE k = [CAST('a' AS Enum8('a' = 1))]
SETTINGS use_partition_pruning = 1;

CREATE TABLE prune_tuple_enum (k Tuple(String, String))
ENGINE = MergeTree PARTITION BY cityHash64(k) ORDER BY tuple();
INSERT INTO prune_tuple_enum VALUES (('a', 'b'));

SELECT count() FROM prune_tuple_enum
WHERE k = (CAST('a' AS Enum8('a' = -2)), CAST('b' AS Enum16('b' = 300)))
SETTINGS use_partition_pruning = 0;
SELECT count() FROM prune_tuple_enum
WHERE k = (CAST('a' AS Enum8('a' = -2)), CAST('b' AS Enum16('b' = 300)))
SETTINGS use_partition_pruning = 1;

DROP TABLE prune_array_enum;
DROP TABLE prune_tuple_enum;

CREATE TABLE prune_nested_enum (k Array(Nullable(Tuple(String, String))))
ENGINE = MergeTree PARTITION BY cityHash64(k) ORDER BY tuple();
INSERT INTO prune_nested_enum VALUES ([('a', 'b')]);

WITH CAST([('a', 'b')], 'Array(Nullable(Tuple(Enum8(\'a\' = -2), Enum16(\'b\' = 300))))') AS v
SELECT count() FROM prune_nested_enum WHERE k = v SETTINGS use_partition_pruning = 0;

WITH CAST([('a', 'b')], 'Array(Nullable(Tuple(Enum8(\'a\' = -2), Enum16(\'b\' = 300))))') AS v
SELECT count() FROM prune_nested_enum WHERE k = v SETTINGS use_partition_pruning = 1;

DROP TABLE prune_nested_enum;
