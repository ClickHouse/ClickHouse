-- The alternative form of a key (its names after the query's rewrite passes) names a constant by its
-- spelling alone, as index analysis names the constants of the filter: `IfTransformStringsToEnumPass`
-- rewrites `if(v > 49, 'a', 'b')` to `toString(if(v > 49, 1, 2))` with `Enum8` constants, which is
-- also the name of the same expression with `UInt8` constants, computing `'1'` and `'2'`. Such a
-- filter must not be matched with the key. Related to issue #103128.

SET use_query_condition_cache = 0;
SET optimize_if_transform_strings_to_enum = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

CREATE TABLE t_pk (id UInt32, v Int32)
ENGINE = MergeTree ORDER BY if(v > 49, 'a', 'b')
SETTINGS index_granularity = 4, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_pk SELECT number, number FROM numbers(100);

CREATE TABLE t_idx (id UInt32, v Int32, INDEX idx if(v > 49, 'a', 'b') TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_idx SELECT number, number FROM numbers(100);

CREATE TABLE t_part (id UInt32, v Int32)
ENGINE = MergeTree PARTITION BY if(v > 49, 'a', 'b') ORDER BY id;
INSERT INTO t_part SELECT number, number FROM numbers(100);

SELECT 'primary key', count() FROM t_pk WHERE toString(if(v > 49, 1, 2)) = '1';
SELECT 'skip index', count() FROM t_idx WHERE toString(if(v > 49, 1, 2)) = '1';
SELECT 'partition key', count() FROM t_part WHERE toString(if(v > 49, 1, 2)) = '1';

-- The keys are still used for the filter with the expression of the key.
SELECT 'primary key', count() FROM t_pk WHERE if(v > 49, 'a', 'b') = 'a' SETTINGS force_primary_key = 1;
SELECT 'skip index', count() FROM t_idx WHERE if(v > 49, 'a', 'b') = 'a' SETTINGS force_data_skipping_indices = 'idx';
SELECT 'partition key', count() FROM t_part WHERE if(v > 49, 'a', 'b') = 'a' SETTINGS max_partitions_to_read = 1;

DROP TABLE t_pk;
DROP TABLE t_idx;
DROP TABLE t_part;
