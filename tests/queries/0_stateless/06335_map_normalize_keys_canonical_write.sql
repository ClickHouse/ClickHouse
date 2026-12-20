SET send_logs_level = 'fatal', async_insert = 0, max_threads = 1, max_insert_threads = 1,
    max_block_size = 8192, max_insert_block_size = 8192, max_insert_block_size_bytes = 0,
    min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;
SET check_query_single_value_result = 1, optimize_functions_to_subcolumns = 1, optimize_throw_if_noop = 1,
    alter_sync = 2, mutations_sync = 2, apply_mutations_on_fly = 0, use_query_cache = 0, log_profile_events = 1,
    use_skip_indexes = 1, use_query_condition_cache = 0, materialize_skip_indexes_on_insert = 1;

-- 1. Strong guardrails reject non-invariant references to `map_normalize_keys` `Map` columns
--    in keys, skip/text indices, projections, TTLs, and constraints (both CREATE and ALTER).
CREATE TABLE ki_bad_order (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY m
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_part (id UInt64, m Map(String, Int64)) ENGINE = MergeTree PARTITION BY length(m) ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_idx_keys (id UInt64, m Map(String, Int64), INDEX idx mapKeys(m) TYPE set(20) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_idx_elem (id UInt64, m Map(String, Int64), INDEX idx mapKeys(m)[1] TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_text (id UInt64, m Map(String, String), INDEX ix mapValues(m) TYPE text(tokenizer = array) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_subcol (id UInt64, m Map(String, Int64), INDEX idx m.keys TYPE set(10) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_proj (id UInt64, m Map(String, Int64), PROJECTION p (SELECT id, mapKeys(m)[1] AS fk ORDER BY id))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_ttl (id UInt64, m Map(String, Int32)) ENGINE = MergeTree ORDER BY id
TTL if(length(m) > 1, toDate('2000-01-01'), toDate('2099-01-01')) DELETE
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_check (id UInt64, m Map(String, Int64), CONSTRAINT two CHECK length(m) = 2)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE ki_bad_alias (id UInt64, m Map(String, Int64), a UInt64 ALIAS length(m), PROJECTION p (SELECT id, sum(a) GROUP BY id))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

-- Enabling `map_normalize_keys` on an existing `basic` table with non-invariant clauses is also rejected.
CREATE TABLE ki_5845_basic_order (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY m
SETTINGS replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';
INSERT INTO ki_5845_basic_order VALUES (1, {'z':1,'a':2});
ALTER TABLE ki_5845_basic_order MODIFY SETTING map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }
DROP TABLE ki_5845_basic_order;

CREATE TABLE ki_5845_basic_proj_override (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic';
ALTER TABLE ki_5845_basic_proj_override ADD PROJECTION p (SELECT id, m ORDER BY id) WITH SETTINGS (map_normalize_keys = 1); -- { serverError BAD_ARGUMENTS }
DROP TABLE ki_5845_basic_proj_override;

-- 2. Invariant key lookup (`m['k']`) and key presence (`mapContains`) ARE allowed everywhere
--    because keep-first canonicalization preserves their semantics identically.
CREATE TABLE ki_5845_invariant
(
    id UInt64,
    m Map(String, Int64),
    v_alias Int64 ALIAS m['k'],
    INDEX idx_k m['k'] TYPE minmax GRANULARITY 1,
    INDEX idx_has mapContains(m, 'k') TYPE set(10) GRANULARITY 1,
    PROJECTION p_k (SELECT id, sum(v_alias) GROUP BY id),
    CONSTRAINT pos CHECK m['k'] >= 0
)
ENGINE = MergeTree
PARTITION BY m['a']
ORDER BY (id, m['k'])
TTL if(m['expire'] > 0, toDate('2000-01-01'), toDate('2099-01-01')) DELETE
SETTINGS replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    materialize_projections_on_insert = 1, index_granularity = 1;
INSERT INTO ki_5845_invariant VALUES (1, {'k':7,'a':2,'k':8}), (2, {'a':3,'k':0}), (3, {'a':2,'expire':1,'k':5,'expire':0});
INSERT INTO ki_5845_invariant VALUES (4, {'k':-1,'a':2}); -- { serverError VIOLATED_CONSTRAINT }
OPTIMIZE TABLE ki_5845_invariant FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT id, m, m['k'], mapContains(m, 'k') FROM ki_5845_invariant ORDER BY id;
SELECT id, sum(v_alias) FROM ki_5845_invariant WHERE id = 1 GROUP BY id ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, optimize_use_projections = 1, preferred_optimize_projection_name = 'p_k', force_optimize_projection_name = 'p_k';
DROP TABLE ki_5845_invariant;

-- Enabling `map_normalize_keys` on an existing `basic` / `with_buckets` table with invariant `PARTITION BY m['a']`
-- succeeds, and subsequent merge normalizes legacy `basic` and `with_buckets` parts identically.
CREATE TABLE ki_5845_legacy_merge (id UInt64, m Map(String, Int64)) ENGINE = MergeTree PARTITION BY m['a'] ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';
SYSTEM STOP MERGES ki_5845_legacy_merge;
INSERT INTO ki_5845_legacy_merge VALUES (1, {'z':1,'a':2,'z':3});
ALTER TABLE ki_5845_legacy_merge MODIFY SETTING map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO ki_5845_legacy_merge VALUES (2, {'c':4,'a':2,'c':5});
ALTER TABLE ki_5845_legacy_merge MODIFY SETTING map_normalize_keys = 1;
INSERT INTO ki_5845_legacy_merge VALUES (3, {'b':6,'a':2,'b':7});
SYSTEM START MERGES ki_5845_legacy_merge;
OPTIMIZE TABLE ki_5845_legacy_merge FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT id, m FROM ki_5845_legacy_merge ORDER BY id;
DROP TABLE ki_5845_legacy_merge;

-- 3. `SimpleAggregateFunction(sumMap, Map)` canonicalizes before in-block `optimize_on_insert` and merge aggregation.
CREATE TABLE ki_5845_sum0 (id UInt64, sm SimpleAggregateFunction(sumMap, Map(String, Int64))) ENGINE = AggregatingMergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
CREATE TABLE ki_5845_sum1 AS ki_5845_sum0;
INSERT INTO ki_5845_sum0 SETTINGS optimize_on_insert = 0 VALUES (1, {'b':10,'b':7}), (1, {'b':20});
INSERT INTO ki_5845_sum1 SETTINGS optimize_on_insert = 1 VALUES (1, {'b':10,'b':7}), (1, {'b':20});
SELECT sumMap(sm) FROM ki_5845_sum0;
SELECT sumMap(sm) FROM ki_5845_sum1;
SELECT id, sm FROM ki_5845_sum0 FINAL;
SELECT id, sm FROM ki_5845_sum1 FINAL;
OPTIMIZE TABLE ki_5845_sum0 FINAL SETTINGS optimize_skip_merged_partitions = 0;
OPTIMIZE TABLE ki_5845_sum1 FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT id, sm FROM ki_5845_sum0;
SELECT id, sm FROM ki_5845_sum1;
DROP TABLE ki_5845_sum0;
DROP TABLE ki_5845_sum1;

-- 4. Non-Map sibling fields of a `Tuple` containing a `Map` are allowed in `ORDER BY`,
--    and `t.m['k']` lookup is allowed too.
CREATE TABLE ki_5845_tuple (id UInt64, m Map(String, Int64), t Tuple(a UInt64, m Map(String, Int64)))
ENGINE = MergeTree ORDER BY (id, t.a, t.m['a'])
SETTINGS replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0,
    min_age_to_force_merge_seconds = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_bytes_to_activate = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1;
INSERT INTO ki_5845_tuple VALUES (3, {'k':31,'b':32,'k':33}, (30, {'z':1,'a':2,'z':9})), (5, {}, (50, {'x':51}));
INSERT INTO ki_5845_tuple VALUES (4, {'z':41,'a':42,'z':43}, (40, {})), (6, {'x':61}, (60, {'k':62,'a':63,'k':64}));
OPTIMIZE TABLE ki_5845_tuple FINAL;
SELECT id, m, t.a, t.m FROM ki_5845_tuple ORDER BY id, t.a;
CHECK TABLE ki_5845_tuple;
DROP TABLE ki_5845_tuple;

-- 5. `MATERIALIZED` column using invariant `m['k']` + `PARTITION BY k`.
CREATE TABLE ki_5845_partition (id UInt64, m Map(String, String), k String MATERIALIZED m['k'])
ENGINE = MergeTree PARTITION BY k ORDER BY id
SETTINGS replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;
INSERT INTO ki_5845_partition (id, m) VALUES (5, {'k':'first','a':'x','k':'last'});
SELECT id, k, m FROM ki_5845_partition WHERE k = 'first' ORDER BY id;
DROP TABLE ki_5845_partition;
