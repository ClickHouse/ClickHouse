-- Tags: no-random-settings, no-random-merge-tree-settings
-- no-random-settings, no-random-merge-tree-settings: EXPLAIN output may differ with random settings.

-- During primary key mark-range analysis, when a primary-key column's value range cannot be derived
-- from the in-memory primary index, fall back to the part's partition minmax range for that column
-- (when it is also a partition column) instead of (-inf, +inf). `use_partition_minmax_for_primary_key_pruning`
-- gates this. For every scenario the EXPLAIN shows fewer PrimaryKey granules with the setting on, and
-- the count is identical with the setting on, off, and with all indexes disabled (no rows are lost).

-- { echo }

-- Counting from partition values or implicit projections would bypass the reads we want to observe.
SET optimize_trivial_count_query = 0;
SET optimize_use_implicit_projections = 0;

-- A) Ascending key, suffix column dropped from the in-memory index (ratio < 1 skips it). event_time is
--    the partition column, so its per-part minmax bounds the dropped column.
DROP TABLE IF EXISTS t_pk_minmax_dropped;
CREATE TABLE t_pk_minmax_dropped (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.01, primary_key_max_suffix_bytes_to_keep_in_memory = 0;
INSERT INTO t_pk_minmax_dropped SELECT number % 100, number % 10 FROM numbers(100);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
DROP TABLE t_pk_minmax_dropped;

-- B) Ascending key, suffix column kept in memory (ratio = 1). The tightening still applies inside
--    KeyCondition where the prefix differs between a granule's two boundary keys and the suffix would
--    otherwise be widened to (-inf, +inf).
DROP TABLE IF EXISTS t_pk_minmax_prefix;
CREATE TABLE t_pk_minmax_prefix (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1;
INSERT INTO t_pk_minmax_prefix SELECT number % 100, number % 10 FROM numbers(100);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_prefix WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_prefix WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_prefix WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_prefix WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_prefix WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000) SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
DROP TABLE t_pk_minmax_prefix;

-- C) Descending (reverse) sort on the dropped suffix column. A column dropped from the in-memory index
--    is analysed in value-ascending order regardless of its declared direction, so the value-ascending
--    minmax applies correctly; the counts must match the no-index baseline.
DROP TABLE IF EXISTS t_pk_minmax_reverse;
CREATE TABLE t_pk_minmax_reverse (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time DESC)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.01, primary_key_max_suffix_bytes_to_keep_in_memory = 0;
INSERT INTO t_pk_minmax_reverse SELECT number % 100, number % 10 FROM numbers(100);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_reverse WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_reverse WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_reverse WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_reverse WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_reverse WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
DROP TABLE t_pk_minmax_reverse;

-- D) Nullable partition + suffix key column. The partition minmax follows the NULLS-LAST convention
--    (NULL maps to +Inf), matching the in-memory index, so NULL rows are not lost.
DROP TABLE IF EXISTS t_pk_minmax_nullable;
CREATE TABLE t_pk_minmax_nullable (p Nullable(Int32), id UInt32)
ENGINE = MergeTree PARTITION BY p ORDER BY (id, p)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0, allow_nullable_key = 1, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.01, primary_key_max_suffix_bytes_to_keep_in_memory = 0;
INSERT INTO t_pk_minmax_nullable SELECT if(number % 7 = 0, NULL, number % 5), number % 10 FROM numbers(50);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_nullable WHERE p IS NULL) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_nullable WHERE p IS NULL) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_nullable WHERE p IS NULL SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_nullable WHERE p IS NULL SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_nullable WHERE p IS NULL SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
SELECT count() FROM t_pk_minmax_nullable WHERE p = 3 SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_nullable WHERE p = 3 SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_nullable WHERE p = 3 SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
DROP TABLE t_pk_minmax_nullable;

-- E) Descending (reverse) sort on a column KEPT in the in-memory index (ratio = 1, so it is not dropped
--    and is reverse-flagged). The value-ascending partition minmax still tightens it: KeyCondition
--    analysis is value-ordered regardless of the column's declared direction.
DROP TABLE IF EXISTS t_pk_minmax_reverse_loaded;
CREATE TABLE t_pk_minmax_reverse_loaded (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time DESC)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1;
INSERT INTO t_pk_minmax_reverse_loaded SELECT number % 100, number % 10 FROM numbers(100);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_reverse_loaded WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_reverse_loaded WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_reverse_loaded WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_reverse_loaded WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_reverse_loaded WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
DROP TABLE t_pk_minmax_reverse_loaded;

-- F) The optimization is applied on both primary-key index-analysis representations
--    (`use_lightweight_primary_key_index_analysis`) when the suffix column is kept in the in-memory index. The
--    sparse representation (the default) tightens the suffix with the partition minmax during the
--    hyperrectangle enumeration, so it prunes the same granules as the full representation, fewer than with the
--    optimization off, and loses no rows.
DROP TABLE IF EXISTS t_pk_minmax_paths_loaded;
CREATE TABLE t_pk_minmax_paths_loaded (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1;
INSERT INTO t_pk_minmax_paths_loaded SELECT number % 100, number % 10 FROM numbers(100);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_paths_loaded WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_lightweight_primary_key_index_analysis = 1, use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_paths_loaded WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_lightweight_primary_key_index_analysis = 0, use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_paths_loaded WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_lightweight_primary_key_index_analysis = 1, use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_paths_loaded WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000) SETTINGS use_lightweight_primary_key_index_analysis = 1, use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_paths_loaded WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000) SETTINGS use_lightweight_primary_key_index_analysis = 0, use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_paths_loaded WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000) SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
DROP TABLE t_pk_minmax_paths_loaded;

-- G) When a key column used by the filter is dropped from the in-memory index but bounded by the partition
--    minmax, the sparse representation extends its analysed prefix to cover that column and applies the bound
--    as a constant range across the whole part. With `use_lightweight_primary_key_index_analysis = 1` the
--    pruning therefore matches the full representation and no rows are lost.
DROP TABLE IF EXISTS t_pk_minmax_paths_dropped;
CREATE TABLE t_pk_minmax_paths_dropped (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.01, primary_key_max_suffix_bytes_to_keep_in_memory = 0;
INSERT INTO t_pk_minmax_paths_dropped SELECT number % 100, number % 10 FROM numbers(100);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_paths_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_lightweight_primary_key_index_analysis = 1, use_partition_minmax_for_primary_key_pruning = 1;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1, actions = 0, pretty = 0 SELECT count() FROM t_pk_minmax_paths_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts%' OR explain LIKE '%Granules%' OR explain LIKE '%Keys%' OR explain LIKE '%Search Algorithm%' OR explain LIKE '%Min-Max%' OR explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' SETTINGS use_lightweight_primary_key_index_analysis = 1, use_partition_minmax_for_primary_key_pruning = 0;
SELECT count() FROM t_pk_minmax_paths_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_lightweight_primary_key_index_analysis = 1, use_partition_minmax_for_primary_key_pruning = 1;
SELECT count() FROM t_pk_minmax_paths_dropped WHERE (id = 0 AND event_time = 10) OR (id >= 3 AND event_time > 1000) SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0;
DROP TABLE t_pk_minmax_paths_dropped;
