-- https://github.com/ClickHouse/ClickHouse/issues/148173
-- `assumeNotNull(k)` returns the value stored under a NULL. A part with a sparse or an omitted `k` does not store it and gives
-- the default instead, but its skip indexes and its partition value were calculated from the original value.

SET use_query_condition_cache = 0, use_skip_indexes_on_data_read = 0;
SET allow_aggregate_partitions_independently = 0, optimize_use_projections = 1, optimize_use_implicit_projections = 0;

SELECT '-- skip indexes';
CREATE TABLE t_index
(
    n UInt64,
    k Nullable(UInt64),
    t Tuple(a Nullable(UInt64), b UInt64),
    INDEX i_set assumeNotNull(k) TYPE set(0),
    INDEX i_minmax assumeNotNull(k) TYPE minmax,
    INDEX i_bloom assumeNotNull(k) TYPE bloom_filter,
    INDEX i_tuple assumeNotNull(t.a) TYPE minmax
)
ENGINE = MergeTree ORDER BY n
SETTINGS index_granularity = 10, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_index SELECT number, nullIf(toUInt64(7), toUInt64(7)), (nullIf(toUInt64(7), toUInt64(7)), number) FROM numbers(100);

SELECT 'set', count() FROM t_index WHERE assumeNotNull(k) = 0 SETTINGS ignore_data_skipping_indices = 'i_minmax,i_bloom';
SELECT 'minmax', count() FROM t_index WHERE assumeNotNull(k) = 0 SETTINGS ignore_data_skipping_indices = 'i_set,i_bloom';
SELECT 'bloom_filter', count() FROM t_index WHERE assumeNotNull(k) = 0 SETTINGS ignore_data_skipping_indices = 'i_set,i_minmax';
SELECT 'tuple element', count() FROM t_index WHERE assumeNotNull(t.a) = 0;
DROP TABLE t_index;

CREATE TABLE t_text
(
    n UInt64,
    s Nullable(String),
    INDEX i assumeNotNull(s) TYPE text(tokenizer = splitByNonAlpha),
    INDEX i_preprocessor s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(assumeNotNull(s)))
)
ENGINE = MergeTree ORDER BY n
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
-- The count comes from the index and not from the column.
SET query_plan_direct_read_from_text_index = 1;
INSERT INTO t_text SELECT number, nullIf(materialize('foo'), if(number % 3, 'foo', 'bar')) FROM numbers(150);
SELECT 'text', count() FROM t_text WHERE hasAnyTokens(assumeNotNull(s), ['foo']);
SELECT 'text preprocessor', count() FROM t_text WHERE hasAnyTokens(s, ['foo']);
-- A merge to a dense column calculates the text indexes again. It does not merge the index files of the sparse part.
ALTER TABLE t_text MODIFY SETTING nullable_serialization_version = 'basic';
OPTIMIZE TABLE t_text FINAL;
SELECT 'text after a merge', serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_text' AND active AND column = 's';
SELECT 'text after a merge', count() FROM t_text WHERE hasAnyTokens(assumeNotNull(s), ['foo']);
SELECT 'text preprocessor after a merge', count() FROM t_text WHERE hasAnyTokens(s, ['foo']);
SELECT 'text after a merge', trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_text WHERE hasAnyTokens(assumeNotNull(s), ['absent']) SETTINGS enable_parallel_replicas = 0)
WHERE explain ILIKE '%Granules: 0/%';
SELECT 'text preprocessor after a merge', trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_text WHERE hasAnyTokens(s, ['absent']) SETTINGS enable_parallel_replicas = 0)
WHERE explain ILIKE '%Granules: 0/%';
DROP TABLE t_text;

SELECT '-- an element was added to the Tuple after the part was written';
SET allow_metadata_only_named_tuple_alter = 1;
CREATE TABLE t_tuple_end (n UInt64, t Tuple(a Nullable(UInt64), b UInt64), INDEX i assumeNotNull(t.a) TYPE minmax)
ENGINE = MergeTree ORDER BY n
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO t_tuple_end SELECT number, (number, number + 1) FROM numbers(100);
ALTER TABLE t_tuple_end MODIFY COLUMN t Tuple(a Nullable(UInt64), b UInt64, c UInt64);
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_tuple_end';
SELECT 'at the end', count() FROM t_tuple_end WHERE assumeNotNull(t.a) = 55;
SELECT 'at the end', trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_tuple_end WHERE assumeNotNull(t.a) = 55 SETTINGS enable_parallel_replicas = 0)
WHERE explain ILIKE '%Granules: 1/%';
DROP TABLE t_tuple_end;

-- `t.a` is sparse and `t.b` is not.
CREATE TABLE t_tuple_begin (n UInt64, t Tuple(a Nullable(UInt64), b UInt64), INDEX i assumeNotNull(t.a) TYPE minmax)
ENGINE = MergeTree ORDER BY n
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO t_tuple_begin SELECT number, (nullIf(toUInt64(7), toUInt64(7)), number + 1) FROM numbers(100);
ALTER TABLE t_tuple_begin MODIFY COLUMN t Tuple(c UInt64, a Nullable(UInt64), b UInt64);
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_tuple_begin';
SELECT 'at the beginning', count() FROM t_tuple_begin WHERE assumeNotNull(t.a) = 0;
DROP TABLE t_tuple_begin;

SET allow_metadata_only_named_tuple_alter = 0;
CREATE TABLE t_tuple_mutation
(
    n UInt64,
    t Tuple(a Nullable(UInt64), b UInt64),
    INDEX i_minmax assumeNotNull(t.a) TYPE minmax,
    INDEX i_set assumeNotNull(t.a) TYPE set(0)
)
ENGINE = MergeTree ORDER BY n
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = '10Gi', skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'basic', ratio_of_defaults_for_sparse_serialization = 0.9;
INSERT INTO t_tuple_mutation SELECT number, (number, number + 1) FROM numbers(100);
ALTER TABLE t_tuple_mutation MODIFY COLUMN t Tuple(a Nullable(UInt64), b UInt64, c UInt64) SETTINGS alter_sync = 2, mutations_sync = 2;
SELECT 'with a mutation', count() FROM t_tuple_mutation WHERE assumeNotNull(t.a) = 55;
SELECT 'with a mutation', trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_tuple_mutation WHERE assumeNotNull(t.a) = 55
    SETTINGS enable_parallel_replicas = 0, ignore_data_skipping_indices = 'i_set')
WHERE explain ILIKE '%Granules: 1/%';
DROP TABLE t_tuple_mutation;

SELECT '-- the index is used if the sparse columns are not Nullable or are not read under NULL';
CREATE TABLE t_index_used (n UInt64, k Nullable(UInt64), f UInt64, g Nullable(UInt64), INDEX i (assumeNotNull(k) + f, g) TYPE minmax)
ENGINE = MergeTree ORDER BY n
SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi', skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0.9;
INSERT INTO t_index_used SELECT number, number, 0, NULL FROM numbers(1000);
SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_index_used' AND active AND column != 'n' ORDER BY column;
SELECT trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_index_used WHERE assumeNotNull(k) + f = 55 SETTINGS enable_parallel_replicas = 0)
WHERE explain ILIKE '%Granules: 1/%';
DROP TABLE t_index_used;

SELECT '-- partition key assumeNotNull(k)';
CREATE TABLE t_part (n UInt64, k Nullable(UInt64)) ENGINE = MergeTree PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_part SELECT number, nullIf(toUInt64(1), number % 2) FROM numbers(10);
INSERT INTO t_part SELECT number, if(number % 2, NULL, toUInt64(2)) FROM numbers(10);
INSERT INTO t_part SELECT number, 3 FROM numbers(10);
SELECT partition, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_part' AND active ORDER BY partition;

SELECT 'pruning', count() FROM t_part WHERE assumeNotNull(k) = 0;
SELECT 'projection', count() FROM t_part WHERE assumeNotNull(k) = 0 SETTINGS optimize_use_implicit_projections = 1;
SELECT 'constant folding', count() FROM t_part WHERE assumeNotNull(k) = 0
SETTINGS use_partition_pruning = 0, use_constant_folding_in_index_analysis = 1;
SELECT 'group by', assumeNotNull(k) AS v, count() FROM t_part GROUP BY v ORDER BY v SETTINGS optimize_use_implicit_projections = 1;
DROP TABLE t_part;

SELECT '-- partition key assumeNotNull(k) % 10: only the parts with NULLs are read, and only if the default can match';
CREATE TABLE t_mod (n UInt64, k Nullable(UInt64)) ENGINE = MergeTree PARTITION BY assumeNotNull(k) % 10 ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_mod SELECT number, nullIf(toUInt64(1), number % 2) FROM numbers(10);
INSERT INTO t_mod SELECT number, if(number % 2, NULL, toUInt64(2)) FROM numbers(10);
INSERT INTO t_mod SELECT number, if(number % 2, 3, 23) FROM numbers(10);
SELECT 'assumeNotNull(k) = 10', trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_mod WHERE assumeNotNull(k) = 10 SETTINGS enable_parallel_replicas = 0)
WHERE explain ILIKE '%Parts: %/3';
SELECT 'assumeNotNull(k) = 9', trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_mod WHERE assumeNotNull(k) = 9 SETTINGS enable_parallel_replicas = 0)
WHERE explain ILIKE '%Parts: %/3';
SELECT 'k = 10', trimLeft(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_mod WHERE k = 10 SETTINGS enable_parallel_replicas = 0)
WHERE explain ILIKE '%Parts: %/3';
DROP TABLE t_mod;

SELECT '-- FINAL';
CREATE TABLE t_final (n UInt64, k Nullable(UInt64), ver UInt64) ENGINE = ReplacingMergeTree(ver) PARTITION BY assumeNotNull(k) ORDER BY (n, k)
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_final SELECT number, nullIf(toUInt64(1), toUInt64(1)), 1 FROM numbers(1000);
INSERT INTO t_final SELECT number, nullIf(toUInt64(2), toUInt64(2)), 2 FROM numbers(1000);
SELECT count() FROM t_final FINAL WHERE assumeNotNull(k) = 0
SETTINGS query_plan_optimize_lazy_final = 1, enable_automatic_decision_for_merging_across_partitions_for_final = 0;
DROP TABLE t_final;

SELECT '-- the column is omitted from the part';
CREATE TABLE t_missing (n UInt64, k Nullable(UInt64)) ENGINE = MergeTree PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_missing SELECT number, nullIf(toUInt64(7), toUInt64(7)) FROM numbers(100);
SELECT groupArray(column) FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_missing' AND active;
SELECT count() FROM t_missing WHERE assumeNotNull(k) = 0;
DROP TABLE t_missing;

SELECT '-- the value was lost before a merge that wrote a dense column';
CREATE TABLE t_merged (n UInt64, k Nullable(UInt64)) ENGINE = MergeTree PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_merged SELECT number, nullIf(toUInt64(7), toUInt64(7)) FROM numbers(100);
ALTER TABLE t_merged MODIFY SETTING nullable_serialization_version = 'basic';
INSERT INTO t_merged SELECT number, 7 FROM numbers(100);
OPTIMIZE TABLE t_merged FINAL;
SELECT rows, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_merged' AND column = 'k' AND active;
SELECT count() FROM t_merged WHERE assumeNotNull(k) = 0;
DROP TABLE t_merged;

SELECT '-- partition key (p, assumeNotNull(k))';
CREATE TABLE t_pair (p UInt8, k Nullable(UInt64)) ENGINE = MergeTree PARTITION BY (p, assumeNotNull(k)) ORDER BY tuple()
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_pair SELECT number % 2, nullIf(toUInt64(7), toUInt64(7)) FROM numbers(100);
SELECT count() FROM t_pair WHERE p = 1 AND assumeNotNull(k) = 0;
SELECT count()
FROM (EXPLAIN SELECT p, count() FROM t_pair GROUP BY p SETTINGS optimize_use_implicit_projections = 1, enable_parallel_replicas = 0)
WHERE explain ILIKE '%_minmax_count_projection%';
DROP TABLE t_pair;

SELECT '-- partition key with a Tuple element';
CREATE TABLE t_tuple (n UInt64, t Tuple(a Nullable(UInt64), b UInt64)) ENGINE = MergeTree
PARTITION BY assumeNotNull(tupleElement(t, 'a')) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_tuple SELECT number, (nullIf(toUInt64(7), toUInt64(7)), number) FROM numbers(10);
SELECT count() FROM t_tuple WHERE assumeNotNull(tupleElement(t, 'a')) = 0;
DROP TABLE t_tuple;

SELECT '-- partition key with another column';
CREATE TABLE t_sum (n UInt64, k Nullable(UInt64), m UInt64) ENGINE = MergeTree PARTITION BY assumeNotNull(k) + m ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_sum SELECT number, nullIf(toUInt64(7), toUInt64(7)), 1 FROM numbers(10);
SELECT count() FROM t_sum WHERE assumeNotNull(k) + m = 1;
DROP TABLE t_sum;

SELECT '-- partition key that throws for the default';
CREATE TABLE t_div (n UInt64, k Nullable(UInt64)) ENGINE = MergeTree PARTITION BY intDiv(10, assumeNotNull(k)) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_div SELECT number, nullIf(toUInt64(5), toUInt64(5)) FROM numbers(10);
SELECT count() FROM t_div WHERE assumeNotNull(k) = 0;
DROP TABLE t_div;

SELECT '-- float partition keys: -0. is equal to the default but has other bits';
CREATE TABLE t_float (n UInt64, k Nullable(Float64)) ENGINE = MergeTree PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, allow_floating_point_partition_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_float SELECT number, nullIf(materialize(-0.), 0.) FROM numbers(100);
SELECT partition, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_float' AND active;
SELECT 'constant folding', count() FROM t_float WHERE reinterpretAsUInt64(assumeNotNull(k)) = 0 SETTINGS use_constant_folding_in_index_analysis = 1;
SELECT 'projection', reinterpretAsUInt64(assumeNotNull(k)) AS v, count() FROM t_float GROUP BY v SETTINGS optimize_use_implicit_projections = 1;
DROP TABLE t_float;

CREATE TABLE t_float_tuple (p UInt8, k Nullable(Float32)) ENGINE = MergeTree
PARTITION BY (p, (assumeNotNull(k), assumeNotNull(k) > 5)) ORDER BY tuple()
SETTINGS allow_nullable_key = 1, allow_floating_point_partition_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_float_tuple SELECT 1, nullIf(materialize(toFloat32(-0.)), 0.) FROM numbers(100);
SELECT partition, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_float_tuple' AND active;
SELECT 'constant folding', count() FROM t_float_tuple WHERE toString((assumeNotNull(k), assumeNotNull(k) > 5)) = '(0,0)'
SETTINGS use_constant_folding_in_index_analysis = 1;
SELECT 'projection', toString((assumeNotNull(k), assumeNotNull(k) > 5)) AS v, count() FROM t_float_tuple GROUP BY v
SETTINGS optimize_use_implicit_projections = 1;
DROP TABLE t_float_tuple;

SELECT '-- a function below assumeNotNull: the value under a NULL depends on the other rows in the block';
SET short_circuit_function_evaluation_for_nulls_threshold = 1;
CREATE TABLE t_calculated (n UInt64, k Nullable(String)) ENGINE = MergeTree PARTITION BY assumeNotNull(empty(k)) ORDER BY n
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_calculated SELECT number, nullIf(materialize('a'), if(number % 2, 'a', 'b')) FROM numbers(100);
SELECT partition, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_calculated' AND active;
SELECT 'pruning', count() FROM t_calculated WHERE assumeNotNull(empty(k)) = 1;
SELECT 'constant folding', count() FROM t_calculated WHERE assumeNotNull(empty(k)) = 1
SETTINGS use_partition_pruning = 0, use_constant_folding_in_index_analysis = 1;
SELECT 'projection', assumeNotNull(empty(k)) AS v, count() FROM t_calculated GROUP BY v ORDER BY v SETTINGS optimize_use_implicit_projections = 1;
DROP TABLE t_calculated;

CREATE TABLE t_lambda (n UInt64, k Nullable(String)) ENGINE = MergeTree PARTITION BY arrayMap(x -> assumeNotNull(concat(k, x)), ['x'])[1] ORDER BY n
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_lambda SELECT number, nullIf(materialize('a'), if(number % 2, 'a', 'b')) FROM numbers(100);
SELECT 'in a lambda', count() FROM t_lambda WHERE arrayMap(x -> assumeNotNull(concat(k, x)), ['x'])[1] = 'x';
DROP TABLE t_lambda;

SELECT '-- the projection is used for NULLs with the default under them';
CREATE TABLE t_default (n UInt64, k Nullable(UInt64)) ENGINE = MergeTree PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1;
INSERT INTO t_default VALUES (1, NULL), (2, 1);
SELECT count()
FROM (EXPLAIN SELECT assumeNotNull(k) AS v, count() FROM t_default GROUP BY v SETTINGS optimize_use_implicit_projections = 1, enable_parallel_replicas = 0)
WHERE explain ILIKE '%_minmax_count_projection%';
DROP TABLE t_default;
