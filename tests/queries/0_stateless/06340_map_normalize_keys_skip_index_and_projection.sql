SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET use_query_condition_cache = 0;
SET mutations_sync = 2;

SELECT '=== 1. Skip indexes on m.key_<k>, m.exists_<k>, and t.m.key_<k> (Wide + Compact + Vertical Merge + UPDATE + CLEAR) ===';

DROP TABLE IF EXISTS t_skp_subcol;
CREATE TABLE t_skp_subcol
(
    id UInt64,
    m Map(String, String),
    t Tuple(m Map(String, String)),
    INDEX idx_key_mm m.key_foo TYPE minmax GRANULARITY 1,
    INDEX idx_key_set m.key_foo TYPE set(10) GRANULARITY 1,
    INDEX idx_key_bf m.key_foo TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_key_tok m.key_foo TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX idx_key_ngram m.key_foo TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 1,
    INDEX idx_key_txt m.key_foo TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX idx_ex_mm m.exists_bar TYPE minmax GRANULARITY 1,
    INDEX idx_tup_mm t.m.key_foo TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 1,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1;

INSERT INTO t_skp_subcol VALUES
    (0, {'z': '9', 'foo': 'alpha_token', 'bar': 'yes', 'foo': 'dup'}, ({'foo': 't_alpha'},)),
    (1, {'foo': 'beta_token', 'other': 'o1'}, ({'foo': 't_beta'},)),
    (2, {'foo': 'gamma_token', 'other': 'o2'}, ({'foo': 't_gamma'},));

-- Insert a second part and force vertical merge to verify subcolumn skip indexes survive vertical merge.
INSERT INTO t_skp_subcol VALUES
    (3, {'foo': 'delta_token', 'other': 'o3'}, ({'foo': 't_delta'},));
OPTIMIZE TABLE t_skp_subcol FINAL;

-- Logical `m['foo']`, `mapContains(m, 'bar')`, and `tupleElement(t, 'm')['foo']` rewrite to subcolumns
-- and ACTUALLY PRUNE GRANULES using every skip index type.
SELECT id, m['foo'] FROM t_skp_subcol WHERE m['foo'] = 'gamma_token' SETTINGS force_data_skipping_indices = 'idx_key_mm';
SELECT id, m['foo'] FROM t_skp_subcol WHERE m['foo'] = 'gamma_token' SETTINGS force_data_skipping_indices = 'idx_key_set';
SELECT id, m['foo'] FROM t_skp_subcol WHERE m['foo'] = 'gamma_token' SETTINGS force_data_skipping_indices = 'idx_key_bf';
SELECT id, m['foo'] FROM t_skp_subcol WHERE m['foo'] = 'gamma_token' SETTINGS force_data_skipping_indices = 'idx_key_tok';
SELECT id, m['foo'] FROM t_skp_subcol WHERE m['foo'] = 'gamma_token' SETTINGS force_data_skipping_indices = 'idx_key_ngram';
SELECT id, m['foo'] FROM t_skp_subcol WHERE hasToken(m['foo'], 'gamma') SETTINGS force_data_skipping_indices = 'idx_key_txt';
SELECT id, mapContains(m, 'bar') FROM t_skp_subcol WHERE mapContains(m, 'bar') = 1 SETTINGS force_data_skipping_indices = 'idx_ex_mm';
SELECT id, tupleElement(t, 'm')['foo'] FROM t_skp_subcol WHERE tupleElement(t, 'm')['foo'] = 't_beta' SETTINGS force_data_skipping_indices = 'idx_tup_mm';

-- Unindexed key `m['other']` still rewrites to `m.key_other` in pure subcolumn queries,
-- while `SELECT m ... WHERE m['other'] = ...` on `basic` does NOT double-read (`m.key_other` absent),
-- and `SELECT m ... WHERE m['foo'] = ...` DOES rewrite to `m.key_foo` so `idx_key_mm` prunes granules!
SELECT countIf(explain LIKE '%m.key_other%') > 0 FROM (EXPLAIN actions = 1 SELECT m['other'] FROM t_skp_subcol);
SELECT countIf(explain LIKE '%m.key_other%') FROM (EXPLAIN actions = 1 SELECT m FROM t_skp_subcol WHERE m['other'] = 'o2');
SELECT countIf(explain LIKE '%m.key_foo%') > 0 FROM (EXPLAIN actions = 1 SELECT m FROM t_skp_subcol WHERE m['foo'] = 'gamma_token');
SELECT id, m FROM t_skp_subcol WHERE m['foo'] = 'gamma_token' SETTINGS force_data_skipping_indices = 'idx_key_mm';

-- P0 mutation regression: `ALTER TABLE UPDATE m = ...` MUST rebuild `idx_key_mm`, `idx_key_bf`, and `idx_ex_mm`!
ALTER TABLE t_skp_subcol UPDATE m = map('foo', 'omega_token', 'bar', 'now_present') WHERE id = 2;
SELECT id, m['foo'], mapContains(m, 'bar') FROM t_skp_subcol WHERE m['foo'] = 'omega_token' SETTINGS force_data_skipping_indices = 'idx_key_mm';
SELECT id, m['foo'] FROM t_skp_subcol WHERE m.key_foo = 'omega_token' SETTINGS force_data_skipping_indices = 'idx_key_bf';
SELECT id FROM t_skp_subcol WHERE mapContains(m, 'bar') = 1 ORDER BY id SETTINGS force_data_skipping_indices = 'idx_ex_mm';

-- `ALTER TABLE CLEAR COLUMN m` drops stale subcolumn skip indexes; subsequent queries return empty/default accurately.
ALTER TABLE t_skp_subcol CLEAR COLUMN m;
SELECT count() FROM t_skp_subcol WHERE m['foo'] = 'omega_token';
SELECT count() FROM t_skp_subcol WHERE m['foo'] = '';
CHECK TABLE t_skp_subcol SETTINGS check_query_single_value_result = 1;
DROP TABLE t_skp_subcol;

-- Verify Compact part + MATERIALIZE INDEX on `m.key_foo` works cleanly.
DROP TABLE IF EXISTS t_skp_compact;
CREATE TABLE t_skp_compact (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1, serialization_info_version = 'with_types', map_normalize_keys = 1, min_bytes_for_wide_part = '1G';
INSERT INTO t_skp_compact VALUES (0, {'foo': 'c0'}), (1, {'foo': 'c1'}), (2, {'foo': 'c2'});
ALTER TABLE t_skp_compact ADD INDEX idx_c_foo m.key_foo TYPE minmax GRANULARITY 1;
ALTER TABLE t_skp_compact MATERIALIZE INDEX idx_c_foo;
SELECT id, m['foo'] FROM t_skp_compact WHERE m['foo'] = 'c1' SETTINGS force_data_skipping_indices = 'idx_c_foo';
DROP TABLE t_skp_compact;

SELECT '=== 2. Skip index on expression form m[k] and mapContains(m, k) still works with opt=1 ===';

DROP TABLE IF EXISTS t_skp_expr;
CREATE TABLE t_skp_expr
(
    id UInt64,
    m Map(String, String),
    INDEX idx_expr_k m['foo'] TYPE minmax GRANULARITY 1,
    INDEX idx_expr_has mapContainsKey(m, 'bar') TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1, serialization_info_version = 'with_types', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_skp_expr VALUES (0, {'foo': 'e0', 'bar': '1'}), (1, {'foo': 'e1'}), (2, {'foo': 'e2'});
SELECT id, m['foo'] FROM t_skp_expr WHERE m['foo'] = 'e1' SETTINGS force_data_skipping_indices = 'idx_expr_k';
SELECT id FROM t_skp_expr WHERE mapContains(m, 'bar') = 1 SETTINGS force_data_skipping_indices = 'idx_expr_has';
DROP TABLE t_skp_expr;

SELECT '=== 3. Projections on m[k] and mapContainsKey(m, k) with default optimize_functions_to_subcolumns = 1 ===';

-- A NORMAL projection `SELECT id, m['k']` runs at FetchColumns and would physically store `m`, so it is rejected.
DROP TABLE IF EXISTS t_proj_norm_bad;
CREATE TABLE t_proj_norm_bad
(
    id UInt64,
    m Map(String, String),
    PROJECTION p_norm (SELECT id, m['k'] ORDER BY m['k'])
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE IF EXISTS t_proj_expr;
CREATE TABLE t_proj_expr
(
    id UInt64,
    m Map(String, String),
    PROJECTION p_agg (SELECT m['k'], count() GROUP BY m['k']),
    PROJECTION p_agg_has (SELECT mapContainsKey(m, 'k'), count() GROUP BY mapContainsKey(m, 'k'))
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    index_granularity = 1,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    materialize_projections_on_insert = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_proj_expr VALUES (1, {'k': 'a', 'z': '1'}), (2, {'k': 'b'}), (3, {'k': 'a', 'x': '2'}), (4, {'z': '9'});

-- Aggregate queries match `p_agg` / `p_agg_has` even with default `optimize_functions_to_subcolumns = 1`.
SELECT m['k'], count() FROM t_proj_expr GROUP BY m['k'] ORDER BY m['k']
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_agg';

SELECT mapContains(m, 'k'), count() FROM t_proj_expr GROUP BY mapContains(m, 'k') ORDER BY mapContains(m, 'k')
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_agg_has';

-- Non-aggregate queries are NOT blocked by aggregate projections and still rewrite to `m.key_k` / `m.exists_k`.
SELECT countIf(explain LIKE '%m.key_k%') > 0 FROM (EXPLAIN actions = 1 SELECT m['k'] FROM t_proj_expr);
SELECT countIf(explain LIKE '%m.exists_k%') > 0 FROM (EXPLAIN actions = 1 SELECT mapContains(m, 'k') FROM t_proj_expr);

DROP TABLE t_proj_expr;

SELECT '=== 4. Projections referencing m.key_<k> / m.exists_<k> ===';

-- 4a. Bare subcolumn in projection SELECT without parent column is cleanly rejected by ClickHouse.
DROP TABLE IF EXISTS t_proj_subcol_bad;
CREATE TABLE t_proj_subcol_bad
(
    id UInt64,
    m Map(String, String),
    PROJECTION p_bad (SELECT id, m.key_k ORDER BY m.key_k)
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError NOT_IMPLEMENTED }

-- 4b. Expression & filtered projections over `m.key_<k>` / `m.exists_<k>`: INSERT, MERGE, UPDATE, ADD COLUMN + MATERIALIZE PROJECTION, and query matching!
DROP TABLE IF EXISTS t_proj_subcol;
CREATE TABLE t_proj_subcol
(
    id UInt64,
    m Map(String, String),
    PROJECTION p_len (SELECT length(m.key_foo), count() GROUP BY length(m.key_foo)),
    PROJECTION p_filt (SELECT id, count() WHERE m.exists_bar = 1 GROUP BY id)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    index_granularity = 1,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    materialize_projections_on_insert = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_proj_subcol VALUES (1, {'foo': 'ab', 'bar': '1'}), (2, {'foo': 'abcd'});
INSERT INTO t_proj_subcol VALUES (3, {'foo': 'xy', 'bar': '1'}), (4, {'foo': 'efgh'});
OPTIMIZE TABLE t_proj_subcol FINAL;

-- Logical queries `length(m['foo'])` and `WHERE mapContains(m, 'bar') = 1` rewrite to `m.key_foo`/`m.exists_bar` and MATCH the projections!
SELECT length(m['foo']), count() FROM t_proj_subcol GROUP BY length(m['foo']) ORDER BY length(m['foo'])
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_len';

SELECT id, count() FROM t_proj_subcol WHERE mapContains(m, 'bar') = 1 GROUP BY id ORDER BY id
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_filt';

-- `ALTER TABLE UPDATE m = ...` MUST rebuild both subcolumn-dependent projections!
ALTER TABLE t_proj_subcol UPDATE m = map('foo', '123456', 'bar', 'yes') WHERE id = 2;
SELECT length(m['foo']), count() FROM t_proj_subcol GROUP BY length(m['foo']) ORDER BY length(m['foo'])
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_len';
SELECT id, count() FROM t_proj_subcol WHERE mapContains(m, 'bar') = 1 GROUP BY id ORDER BY id
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_filt';

-- `ALTER TABLE ADD PROJECTION ...` + `MATERIALIZE PROJECTION` (including over a newly added Map column absent from older parts).
ALTER TABLE t_proj_subcol ADD COLUMN m2 Map(String, String) DEFAULT map();
ALTER TABLE t_proj_subcol ADD PROJECTION p_m2 (SELECT length(m2.key_k), count() GROUP BY length(m2.key_k));
ALTER TABLE t_proj_subcol MATERIALIZE PROJECTION p_m2;
SELECT length(m2['k']), count() FROM t_proj_subcol GROUP BY length(m2['k']) ORDER BY length(m2['k'])
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p_m2';

CHECK TABLE t_proj_subcol SETTINGS check_query_single_value_result = 1;
DROP TABLE t_proj_subcol;

SELECT '=== 5. Setting tier and shadowed dotted columns next to normalized Map ===';

SELECT name, tier FROM system.merge_tree_settings WHERE name = 'map_normalize_keys';

DROP TABLE IF EXISTS t_shadow_exists;
CREATE TABLE t_shadow_exists (id UInt64, a Map(String, UInt64), `a.exists_x` String)
ENGINE = MergeTree ORDER BY `a.exists_x.y`
SETTINGS share_nested_offsets = 0, serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_shadow_exists VALUES (1, map('x.y', 11), '(1)'), (2, map('other', 22), '(0)');
ALTER TABLE t_shadow_exists MODIFY COLUMN `a.exists_x` Tuple(y UInt8) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT id, `a.exists_x.y` FROM t_shadow_exists ORDER BY id;
DROP TABLE t_shadow_exists;

DROP TABLE IF EXISTS t_shadow_proj_norm;
CREATE TABLE t_shadow_proj_norm (id UInt64, a Map(String, UInt64), `a.key_x` Tuple(y UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 0, serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_shadow_proj_norm VALUES (1, map('x.y', 11), tuple(55)), (2, map('x.y', 22), tuple(44));
ALTER TABLE t_shadow_proj_norm ADD PROJECTION p (SELECT sum(`a.key_x.y`));
ALTER TABLE t_shadow_proj_norm MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
OPTIMIZE TABLE t_shadow_proj_norm FINAL;
SELECT sum(`a.key_x.y`) FROM t_shadow_proj_norm SETTINGS optimize_use_projections = 0;
SELECT sum(`a.key_x.y`) FROM t_shadow_proj_norm SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE t_shadow_proj_norm;

SELECT 'OK';
